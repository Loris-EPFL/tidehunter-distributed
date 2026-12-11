# Fair benchmark desktop rehearsal

Worktree `scratch/W4/fair-rehearsal`, branch `feat/fair-rehearsal`, base commit
`663a2214`. Desktop only: no GCP launch, no AWS call. Desktop numbers are
correctness evidence only.

## What runs

`fair_campaign.matrix("desktop")` is the cell list: 278 cells, 139 distributed
and 139 native.

| question | distributed | native twins | design |
|---|---|---|---|
| Q1 service cost | 120 | 120 | closed loop c1/4/8/16 per mix and value size |
| Q2 capacity | 9 | 9 | open loop 10 s window after 2 s warm-up, 3 rates |
| Q5 write shape | 8 | 8 | `put_batch` 32 and 256, closed loop c1/4/8/16 |
| Q6 application | 2 | 2 | Sui mainnet replay, depth 1 and 4, 4096 repetitions, 15 s minimum |

Q3 and Q4 are cloud-only cell families by profile definition: sealed large
datasets need host page-cache caps and a prepared image. They are not part of
the desktop profile. The Sui replay runs on both backends: the rehearsal route
prepares the live NVMe-oF external remote configuration the controller needs,
which the profile's standalone config emitter cannot produce.

The local route caps a cell's dataset at `rehearse_kv --max-keys` (8192 here),
and `fair_rehearsal prepare` applies the same cap to the native twin, so both
backends see one dataset. Each distributed cell also records
`rehearsal_dataset_keys_from` when the cap binds inside the rehearsal.

## Commands

Binary: guest-ABI build of `663a2214` plus this branch's harness changes, built
with the documented `tidehunter-gcp-build` route
(`~/th/fr/build.sh`, `cloud_package.py snapshot` + `build --focused`).

```sh
ssh hybr1d@192.168.1.47
export TH_REHEARSAL_CPUSET=0-4,6-12,16-20,22-28
export TH_REHEARSAL_WRITE_BPS=200mb
export TH_LOCAL_UNREVIEWED_CELLS=1
export TH_SOURCE_REVISION=663a221414ee48bdf3233ec8201c3d6ad86db126
export TH_SOURCE_SHA256=a7e210b9f970b5b431646c86d47c06a408bfe048cdb344005487f866f8778887
# The store reader follows the driver's work root (rehearse_kv.OWNER_WORK, the
# loop ext4); set this only to override it explicitly:
# export TH_REHEARSAL_DRIVER_WORK=/var/lib/th-reh/ext4
W=$HOME/Desktop/PDM/TideHunter/scratch/Wave3/gate/desktop-2026-12-06-d9630726/reg-gate-r3/with_slots_4h.sh
D=$HOME/th/src/fair-rehearsal/experiments/kv-comparison/fair_rehearsal.py

python3 $D prepare --root $HOME/th/fr/run1 --max-keys 8192
$W python3 $D distributed --root $HOME/th/fr/run1 \
  --binary $HOME/th/fr/out/runtime/bin/kv-research --libs $HOME/th/fr/out/runtime/lib \
  --tag fr1 --hours 4
$W python3 $D native --root $HOME/th/fr/run1 \
  --binary $HOME/th/fr/out/runtime/bin/kv-research \
  --libs $HOME/th/fr/out/runtime/lib --revision <same revision>
python3 $D validate --root $HOME/th/fr/run1
```

A late harness fix changed the Q5 call budgets, so the Q5 cells were rerun on
both backends in the same root (`distributed ... --only q5 --only q6`, `native
... --only q5 --only q6`; `--only` appends a family selector and the driver
accepts any number of them); the other cells were untouched by the fix. The Q6 cells were
added after the first pass and run the same way (`--only q6`, distributed tag
`fr1w`, then the native twins). `validate --only <family>` re-checks one family
and merges its rows into the previous report, because a cleaned store can no
longer substantiate the cells it held. The batch-width bisect used its own root
(`~/th/fr/bisect`) with keys 4096, 512 warm-up calls and 1024 measurement calls
per cell.

`distributed` runs the real campaign controller on the local live NVMe-oF
route (`experiments/gcp-rdma/rehearse_kv.py`): one privileged driver container,
one coordinator and five owner containers, kernel nvmet-tcp targets, buffered
backing, a scoped dummy link. Each chunk keeps the fleet up across its cells.
A cell failure aborts its chunk; the driver records the cell, keeps every
checkpoint the chunk made, and resumes the remaining cells in a new chunk tag.

Every cell artifact is validated from the rehearsal store or the native
output directory:

- `summary.json` with `status: completed`; `samples.csv`; `manifest.json`;
  `thread-cpu.json`; `measurement-read-evidence.json` (native WAL page-cache
  residency or live NVMe-oF window counters);
- for time-bound cells also `rate-trace.csv` and the `steady_state` verdict;
  a count-bound cell has no rate trace by design;
- twin parity: the native twin config and its distributed source config are
  compared field by field after dropping the documented backend and identity
  fields (`backend`, `case_id`, `namespace`, the two measurement gates);
- memory: the distributed fleet's container cgroups are polled (peak
  `memory.current`, `memory.events` OOM kills, `memory.max`), the native client
  peak is `VmHWM`;
- closed-loop series qualification runs `analyze.series_from_runs` per
  (question, backend, owners, workload family).

## Kernel check

`journalctl -k --since <start>` for `Bad page|BUG:|Oops|general protection`
must be empty for the run window.

## Results

Run window: 2026-12-11 07:16 to 09:10 (Europe/Paris). Binary: guest-ABI build of
`663a2214` with this branch's harness changes, built from a frozen source
snapshot (`cloud_package.py snapshot`, tree digest
`a7e210b9f970b5b431646c86d47c06a408bfe048cdb344005487f866f8778887`), sha256
`f6238d83a47006b9699fe8e9cbcf2cc0299ee4ee61d085ab90df963e44493ff0`.

### Matrix outcome

| question | cells | pass | fail | notes |
|---|---|---|---|---|
| Q1 service cost | 240 | 240 | 0 | 120 distributed (o1, o2) and 120 native twins |
| Q2 capacity | 18 | 18 | 0 | 9 distributed (o1, o2) and 9 native; all steady |
| Q5 write shape | 16 | 11 | 5 | native 8/8; distributed 3/8 |
| Q6 replay | 4 | 2 | 2 | native twins pass; both distributed depths fail |
| total | 278 | 271 | 7 | |

Every cell ran. All seven failures are distributed cells that hit an engine
`EIO` on the leased write path; the reason is in "Defects".

The rehearsal checks that a capacity cell's artifacts exist and that its steady
verdict is present; it does not claim a capacity value from these desktop
numbers (a capacity point also needs zero rejections and the p99 targets).

Q2 steady-state verdicts: all 18 cells `steady = true`, second-half over
first-half completion ratio 0.990 to 1.004 over the 10 s window. Offered rates
of 1000, 5000 and 20000 calls/s yielded 10000, about 50000 and about 198000
measured completions after the 2 s warm-up; no rejections on either backend.

Q6: the native replay twins pass at depth 1 and 4 with 4096 repetitions (about
19 s of measurement, above the 15 s minimum), using the small native WAL
geometry that the cell states, so the twin's geometry matches its source. Both
distributed cells fail with
the same leased-write `EIO` as the Q5 cells: depth 1 at sequence 13621 and
depth 4 at sequence 4642 (`owner=Some(0) stage=live_group: leased write failed,
errno 5`). The mainnet fixture commits complete batches of up to 519 members,
above the 128 members that pass the batch-width bisect.

Artifacts, of 278 cells:

| artifact | present | note |
|---|---|---|
| `summary.json` | 278 | 7 failures carry `status: failed` and are listed |
| `samples.csv` | 278 | partial rows on the failing cells |
| `manifest.json` | 278 | |
| `thread-cpu.json` | 272 | absent on all 4 replay cells (replay has no client sampler) and 2 of the 7 failing cells (client stopped before it wrote) |
| `measurement-read-evidence.json` | 276 | absent on the 2 native replay twins (the file is written for live NVMe-oF windows; the replay carries `physical` counters and write amplification in its profile) |
| `rate-trace.csv` and `steady_state` | 18 of 18 time-bound cells | count-bound cells have no trace by design |

Native residency: the native Value-WAL page-cache resident fraction at the
measurement end gate was 0.90 to 1.00 over all native synthetic cells. Native
peak `VmHWM` was 3.08 GiB at most (8 KiB put-new cells, 1.9 GiB dataset),
below the cell `max_bytes` bound of 16 GiB.

Distributed fleet memory: the first chunks were polled before the poller
resolved all six containers and before it read `memory.stat`, so for those
chunks only the coordinator's `memory.current` exists. That number is
cache-dominated and sits at the 4 GiB limit (4,294,815,744 B observed against
4,294,967,296 B) with `oom_kill: 0`; it is not evidence of a process-memory
bound violation. Chunks after the poller fix sampled owners as well:

| role | limit | peak `anon` | peak `current` | OOM kills |
|---|---|---|---|---|
| coordinator | 4 GiB | not sampled in the main run | 4,295,933,952 B (cache) | 0 |
| owner 0 (busiest) | 900 MiB | not sampled in the main run | 174,772,224 B | 0 |
| owners 1-4 | 900 MiB | not sampled in the main run | 7,520,256 B at most | 0 |

No container was killed and `validation.json` reports `memory_over_limit: {}`.
The poller now samples `memory.stat` (`anon`, `file`, `shmem`, `kernel`) and
the `memory.events` counters, and judges the bound on `anon` and `oom_kill`;
the first dedicated run that exercises it is the rerun of the failed cells.

Twin parity: 139 native twins compared with their distributed sources field by
field after dropping the documented backend and identity fields; 0 differences.
The identity fields are `backend`, `case_id`, `namespace` and the two
measurement gates. `key_namespace_hex` is also excluded, and that one is a real
local difference: the controller gives each distributed case a 16-byte key
namespace derived from its run prefix and repeat (`apply_case_namespace`,
`experiments/kv-comparison/cloud_controller.py:260`), while a native cell run
outside the controller gets a fresh random namespace (`key_namespace_hex`,
`benchmarks/kv-research/src/config.rs:471`, `runner.rs:80`). The logical key
order, distribution, operation mix and value bytes are identical; only the
physical key prefix differs, and both backends hash it the same way. On the
cloud fleet both twins run through the controller and share one namespace.

Closed-loop series qualification (`analyze.series_from_runs`, one series per
question, backend, owner count and workload family): 84 series. 83 series
files are kept and all report `has saturated points` (the plan's expected
shape: only the c1 point qualifies, higher fan-out points are waiting). The
`put_batch256` distributed series is rejected because its c1 cell is one of the
failed cells and holds no successful timed call.

Kernel: `journalctl -k --since 07:00 --until 09:12` has 0 lines matching
`Bad page|BUG:|Oops|general protection` over the whole run window.

### Per-cell table

| question | cell | backend / owners | status |
|---|---|---|---|
| q1 | get-many-32-s1024-c1-o1 | native | pass |
| q1 | get-many-32-s1024-c1-o1 | distributed o1 | pass |
| q1 | get-many-32-s1024-c1-o2 | native | pass |
| q1 | get-many-32-s1024-c1-o2 | distributed o2 | pass |
| q1 | get-many-32-s1024-c16-o1 | native | pass |
| q1 | get-many-32-s1024-c16-o1 | distributed o1 | pass |
| q1 | get-many-32-s1024-c4-o1 | native | pass |
| q1 | get-many-32-s1024-c4-o1 | distributed o1 | pass |
| q1 | get-many-32-s1024-c8-o1 | native | pass |
| q1 | get-many-32-s1024-c8-o1 | distributed o1 | pass |
| q1 | get-many-32-s1024-c8-o2 | native | pass |
| q1 | get-many-32-s1024-c8-o2 | distributed o2 | pass |
| q1 | get-many-32-s512-c1-o1 | native | pass |
| q1 | get-many-32-s512-c1-o1 | distributed o1 | pass |
| q1 | get-many-32-s512-c1-o2 | native | pass |
| q1 | get-many-32-s512-c1-o2 | distributed o2 | pass |
| q1 | get-many-32-s512-c16-o1 | native | pass |
| q1 | get-many-32-s512-c16-o1 | distributed o1 | pass |
| q1 | get-many-32-s512-c4-o1 | native | pass |
| q1 | get-many-32-s512-c4-o1 | distributed o1 | pass |
| q1 | get-many-32-s512-c8-o1 | native | pass |
| q1 | get-many-32-s512-c8-o1 | distributed o1 | pass |
| q1 | get-many-32-s512-c8-o2 | native | pass |
| q1 | get-many-32-s512-c8-o2 | distributed o2 | pass |
| q1 | get-many-32-s64-c1-o1 | native | pass |
| q1 | get-many-32-s64-c1-o1 | distributed o1 | pass |
| q1 | get-many-32-s64-c1-o2 | native | pass |
| q1 | get-many-32-s64-c1-o2 | distributed o2 | pass |
| q1 | get-many-32-s64-c16-o1 | native | pass |
| q1 | get-many-32-s64-c16-o1 | distributed o1 | pass |
| q1 | get-many-32-s64-c4-o1 | native | pass |
| q1 | get-many-32-s64-c4-o1 | distributed o1 | pass |
| q1 | get-many-32-s64-c8-o1 | native | pass |
| q1 | get-many-32-s64-c8-o1 | distributed o1 | pass |
| q1 | get-many-32-s64-c8-o2 | native | pass |
| q1 | get-many-32-s64-c8-o2 | distributed o2 | pass |
| q1 | get-many-32-s8192-c1-o1 | native | pass |
| q1 | get-many-32-s8192-c1-o1 | distributed o1 | pass |
| q1 | get-many-32-s8192-c1-o2 | native | pass |
| q1 | get-many-32-s8192-c1-o2 | distributed o2 | pass |
| q1 | get-many-32-s8192-c16-o1 | native | pass |
| q1 | get-many-32-s8192-c16-o1 | distributed o1 | pass |
| q1 | get-many-32-s8192-c4-o1 | native | pass |
| q1 | get-many-32-s8192-c4-o1 | distributed o1 | pass |
| q1 | get-many-32-s8192-c8-o1 | native | pass |
| q1 | get-many-32-s8192-c8-o1 | distributed o1 | pass |
| q1 | get-many-32-s8192-c8-o2 | native | pass |
| q1 | get-many-32-s8192-c8-o2 | distributed o2 | pass |
| q1 | mixed-50-50-s1024-c1-o1 | native | pass |
| q1 | mixed-50-50-s1024-c1-o1 | distributed o1 | pass |
| q1 | mixed-50-50-s1024-c1-o2 | native | pass |
| q1 | mixed-50-50-s1024-c1-o2 | distributed o2 | pass |
| q1 | mixed-50-50-s1024-c16-o1 | native | pass |
| q1 | mixed-50-50-s1024-c16-o1 | distributed o1 | pass |
| q1 | mixed-50-50-s1024-c4-o1 | native | pass |
| q1 | mixed-50-50-s1024-c4-o1 | distributed o1 | pass |
| q1 | mixed-50-50-s1024-c8-o1 | native | pass |
| q1 | mixed-50-50-s1024-c8-o1 | distributed o1 | pass |
| q1 | mixed-50-50-s1024-c8-o2 | native | pass |
| q1 | mixed-50-50-s1024-c8-o2 | distributed o2 | pass |
| q1 | mixed-50-50-s512-c1-o1 | native | pass |
| q1 | mixed-50-50-s512-c1-o1 | distributed o1 | pass |
| q1 | mixed-50-50-s512-c1-o2 | native | pass |
| q1 | mixed-50-50-s512-c1-o2 | distributed o2 | pass |
| q1 | mixed-50-50-s512-c16-o1 | native | pass |
| q1 | mixed-50-50-s512-c16-o1 | distributed o1 | pass |
| q1 | mixed-50-50-s512-c4-o1 | native | pass |
| q1 | mixed-50-50-s512-c4-o1 | distributed o1 | pass |
| q1 | mixed-50-50-s512-c8-o1 | native | pass |
| q1 | mixed-50-50-s512-c8-o1 | distributed o1 | pass |
| q1 | mixed-50-50-s512-c8-o2 | native | pass |
| q1 | mixed-50-50-s512-c8-o2 | distributed o2 | pass |
| q1 | mixed-50-50-s64-c1-o1 | native | pass |
| q1 | mixed-50-50-s64-c1-o1 | distributed o1 | pass |
| q1 | mixed-50-50-s64-c1-o2 | native | pass |
| q1 | mixed-50-50-s64-c1-o2 | distributed o2 | pass |
| q1 | mixed-50-50-s64-c16-o1 | native | pass |
| q1 | mixed-50-50-s64-c16-o1 | distributed o1 | pass |
| q1 | mixed-50-50-s64-c4-o1 | native | pass |
| q1 | mixed-50-50-s64-c4-o1 | distributed o1 | pass |
| q1 | mixed-50-50-s64-c8-o1 | native | pass |
| q1 | mixed-50-50-s64-c8-o1 | distributed o1 | pass |
| q1 | mixed-50-50-s64-c8-o2 | native | pass |
| q1 | mixed-50-50-s64-c8-o2 | distributed o2 | pass |
| q1 | mixed-50-50-s8192-c1-o1 | native | pass |
| q1 | mixed-50-50-s8192-c1-o1 | distributed o1 | pass |
| q1 | mixed-50-50-s8192-c1-o2 | native | pass |
| q1 | mixed-50-50-s8192-c1-o2 | distributed o2 | pass |
| q1 | mixed-50-50-s8192-c16-o1 | native | pass |
| q1 | mixed-50-50-s8192-c16-o1 | distributed o1 | pass |
| q1 | mixed-50-50-s8192-c4-o1 | native | pass |
| q1 | mixed-50-50-s8192-c4-o1 | distributed o1 | pass |
| q1 | mixed-50-50-s8192-c8-o1 | native | pass |
| q1 | mixed-50-50-s8192-c8-o1 | distributed o1 | pass |
| q1 | mixed-50-50-s8192-c8-o2 | native | pass |
| q1 | mixed-50-50-s8192-c8-o2 | distributed o2 | pass |
| q1 | put-new-s1024-c1-o1 | native | pass |
| q1 | put-new-s1024-c1-o1 | distributed o1 | pass |
| q1 | put-new-s1024-c1-o2 | native | pass |
| q1 | put-new-s1024-c1-o2 | distributed o2 | pass |
| q1 | put-new-s1024-c16-o1 | native | pass |
| q1 | put-new-s1024-c16-o1 | distributed o1 | pass |
| q1 | put-new-s1024-c4-o1 | native | pass |
| q1 | put-new-s1024-c4-o1 | distributed o1 | pass |
| q1 | put-new-s1024-c8-o1 | native | pass |
| q1 | put-new-s1024-c8-o1 | distributed o1 | pass |
| q1 | put-new-s1024-c8-o2 | native | pass |
| q1 | put-new-s1024-c8-o2 | distributed o2 | pass |
| q1 | put-new-s512-c1-o1 | native | pass |
| q1 | put-new-s512-c1-o1 | distributed o1 | pass |
| q1 | put-new-s512-c1-o2 | native | pass |
| q1 | put-new-s512-c1-o2 | distributed o2 | pass |
| q1 | put-new-s512-c16-o1 | native | pass |
| q1 | put-new-s512-c16-o1 | distributed o1 | pass |
| q1 | put-new-s512-c4-o1 | native | pass |
| q1 | put-new-s512-c4-o1 | distributed o1 | pass |
| q1 | put-new-s512-c8-o1 | native | pass |
| q1 | put-new-s512-c8-o1 | distributed o1 | pass |
| q1 | put-new-s512-c8-o2 | native | pass |
| q1 | put-new-s512-c8-o2 | distributed o2 | pass |
| q1 | put-new-s64-c1-o1 | native | pass |
| q1 | put-new-s64-c1-o1 | distributed o1 | pass |
| q1 | put-new-s64-c1-o2 | native | pass |
| q1 | put-new-s64-c1-o2 | distributed o2 | pass |
| q1 | put-new-s64-c16-o1 | native | pass |
| q1 | put-new-s64-c16-o1 | distributed o1 | pass |
| q1 | put-new-s64-c4-o1 | native | pass |
| q1 | put-new-s64-c4-o1 | distributed o1 | pass |
| q1 | put-new-s64-c8-o1 | native | pass |
| q1 | put-new-s64-c8-o1 | distributed o1 | pass |
| q1 | put-new-s64-c8-o2 | native | pass |
| q1 | put-new-s64-c8-o2 | distributed o2 | pass |
| q1 | put-new-s8192-c1-o1 | native | pass |
| q1 | put-new-s8192-c1-o1 | distributed o1 | pass |
| q1 | put-new-s8192-c1-o2 | native | pass |
| q1 | put-new-s8192-c1-o2 | distributed o2 | pass |
| q1 | put-new-s8192-c16-o1 | native | pass |
| q1 | put-new-s8192-c16-o1 | distributed o1 | pass |
| q1 | put-new-s8192-c4-o1 | native | pass |
| q1 | put-new-s8192-c4-o1 | distributed o1 | pass |
| q1 | put-new-s8192-c8-o1 | native | pass |
| q1 | put-new-s8192-c8-o1 | distributed o1 | pass |
| q1 | put-new-s8192-c8-o2 | native | pass |
| q1 | put-new-s8192-c8-o2 | distributed o2 | pass |
| q1 | read-uniform-s1024-c1-o1 | native | pass |
| q1 | read-uniform-s1024-c1-o1 | distributed o1 | pass |
| q1 | read-uniform-s1024-c1-o2 | native | pass |
| q1 | read-uniform-s1024-c1-o2 | distributed o2 | pass |
| q1 | read-uniform-s1024-c16-o1 | native | pass |
| q1 | read-uniform-s1024-c16-o1 | distributed o1 | pass |
| q1 | read-uniform-s1024-c4-o1 | native | pass |
| q1 | read-uniform-s1024-c4-o1 | distributed o1 | pass |
| q1 | read-uniform-s1024-c8-o1 | native | pass |
| q1 | read-uniform-s1024-c8-o1 | distributed o1 | pass |
| q1 | read-uniform-s1024-c8-o2 | native | pass |
| q1 | read-uniform-s1024-c8-o2 | distributed o2 | pass |
| q1 | read-uniform-s512-c1-o1 | native | pass |
| q1 | read-uniform-s512-c1-o1 | distributed o1 | pass |
| q1 | read-uniform-s512-c1-o2 | native | pass |
| q1 | read-uniform-s512-c1-o2 | distributed o2 | pass |
| q1 | read-uniform-s512-c16-o1 | native | pass |
| q1 | read-uniform-s512-c16-o1 | distributed o1 | pass |
| q1 | read-uniform-s512-c4-o1 | native | pass |
| q1 | read-uniform-s512-c4-o1 | distributed o1 | pass |
| q1 | read-uniform-s512-c8-o1 | native | pass |
| q1 | read-uniform-s512-c8-o1 | distributed o1 | pass |
| q1 | read-uniform-s512-c8-o2 | native | pass |
| q1 | read-uniform-s512-c8-o2 | distributed o2 | pass |
| q1 | read-uniform-s64-c1-o1 | native | pass |
| q1 | read-uniform-s64-c1-o1 | distributed o1 | pass |
| q1 | read-uniform-s64-c1-o2 | native | pass |
| q1 | read-uniform-s64-c1-o2 | distributed o2 | pass |
| q1 | read-uniform-s64-c16-o1 | native | pass |
| q1 | read-uniform-s64-c16-o1 | distributed o1 | pass |
| q1 | read-uniform-s64-c4-o1 | native | pass |
| q1 | read-uniform-s64-c4-o1 | distributed o1 | pass |
| q1 | read-uniform-s64-c8-o1 | native | pass |
| q1 | read-uniform-s64-c8-o1 | distributed o1 | pass |
| q1 | read-uniform-s64-c8-o2 | native | pass |
| q1 | read-uniform-s64-c8-o2 | distributed o2 | pass |
| q1 | read-uniform-s8192-c1-o1 | native | pass |
| q1 | read-uniform-s8192-c1-o1 | distributed o1 | pass |
| q1 | read-uniform-s8192-c1-o2 | native | pass |
| q1 | read-uniform-s8192-c1-o2 | distributed o2 | pass |
| q1 | read-uniform-s8192-c16-o1 | native | pass |
| q1 | read-uniform-s8192-c16-o1 | distributed o1 | pass |
| q1 | read-uniform-s8192-c4-o1 | native | pass |
| q1 | read-uniform-s8192-c4-o1 | distributed o1 | pass |
| q1 | read-uniform-s8192-c8-o1 | native | pass |
| q1 | read-uniform-s8192-c8-o1 | distributed o1 | pass |
| q1 | read-uniform-s8192-c8-o2 | native | pass |
| q1 | read-uniform-s8192-c8-o2 | distributed o2 | pass |
| q1 | read-zipf99-s1024-c1-o1 | native | pass |
| q1 | read-zipf99-s1024-c1-o1 | distributed o1 | pass |
| q1 | read-zipf99-s1024-c1-o2 | native | pass |
| q1 | read-zipf99-s1024-c1-o2 | distributed o2 | pass |
| q1 | read-zipf99-s1024-c16-o1 | native | pass |
| q1 | read-zipf99-s1024-c16-o1 | distributed o1 | pass |
| q1 | read-zipf99-s1024-c4-o1 | native | pass |
| q1 | read-zipf99-s1024-c4-o1 | distributed o1 | pass |
| q1 | read-zipf99-s1024-c8-o1 | native | pass |
| q1 | read-zipf99-s1024-c8-o1 | distributed o1 | pass |
| q1 | read-zipf99-s1024-c8-o2 | native | pass |
| q1 | read-zipf99-s1024-c8-o2 | distributed o2 | pass |
| q1 | read-zipf99-s512-c1-o1 | native | pass |
| q1 | read-zipf99-s512-c1-o1 | distributed o1 | pass |
| q1 | read-zipf99-s512-c1-o2 | native | pass |
| q1 | read-zipf99-s512-c1-o2 | distributed o2 | pass |
| q1 | read-zipf99-s512-c16-o1 | native | pass |
| q1 | read-zipf99-s512-c16-o1 | distributed o1 | pass |
| q1 | read-zipf99-s512-c4-o1 | native | pass |
| q1 | read-zipf99-s512-c4-o1 | distributed o1 | pass |
| q1 | read-zipf99-s512-c8-o1 | native | pass |
| q1 | read-zipf99-s512-c8-o1 | distributed o1 | pass |
| q1 | read-zipf99-s512-c8-o2 | native | pass |
| q1 | read-zipf99-s512-c8-o2 | distributed o2 | pass |
| q1 | read-zipf99-s64-c1-o1 | native | pass |
| q1 | read-zipf99-s64-c1-o1 | distributed o1 | pass |
| q1 | read-zipf99-s64-c1-o2 | native | pass |
| q1 | read-zipf99-s64-c1-o2 | distributed o2 | pass |
| q1 | read-zipf99-s64-c16-o1 | native | pass |
| q1 | read-zipf99-s64-c16-o1 | distributed o1 | pass |
| q1 | read-zipf99-s64-c4-o1 | native | pass |
| q1 | read-zipf99-s64-c4-o1 | distributed o1 | pass |
| q1 | read-zipf99-s64-c8-o1 | native | pass |
| q1 | read-zipf99-s64-c8-o1 | distributed o1 | pass |
| q1 | read-zipf99-s64-c8-o2 | native | pass |
| q1 | read-zipf99-s64-c8-o2 | distributed o2 | pass |
| q1 | read-zipf99-s8192-c1-o1 | native | pass |
| q1 | read-zipf99-s8192-c1-o1 | distributed o1 | pass |
| q1 | read-zipf99-s8192-c1-o2 | native | pass |
| q1 | read-zipf99-s8192-c1-o2 | distributed o2 | pass |
| q1 | read-zipf99-s8192-c16-o1 | native | pass |
| q1 | read-zipf99-s8192-c16-o1 | distributed o1 | pass |
| q1 | read-zipf99-s8192-c4-o1 | native | pass |
| q1 | read-zipf99-s8192-c4-o1 | distributed o1 | pass |
| q1 | read-zipf99-s8192-c8-o1 | native | pass |
| q1 | read-zipf99-s8192-c8-o1 | distributed o1 | pass |
| q1 | read-zipf99-s8192-c8-o2 | native | pass |
| q1 | read-zipf99-s8192-c8-o2 | distributed o2 | pass |
| q2 | put-new-64-1000-o1 | native | pass |
| q2 | put-new-64-1000-o1 | distributed o1 | pass |
| q2 | put-new-64-20000-o1 | native | pass |
| q2 | put-new-64-20000-o1 | distributed o1 | pass |
| q2 | put-new-64-5000-o1 | native | pass |
| q2 | put-new-64-5000-o1 | distributed o1 | pass |
| q2 | read-1k-1000-o1 | native | pass |
| q2 | read-1k-1000-o1 | distributed o1 | pass |
| q2 | read-1k-1000-o2 | native | pass |
| q2 | read-1k-1000-o2 | distributed o2 | pass |
| q2 | read-1k-20000-o1 | native | pass |
| q2 | read-1k-20000-o1 | distributed o1 | pass |
| q2 | read-1k-20000-o2 | native | pass |
| q2 | read-1k-20000-o2 | distributed o2 | pass |
| q2 | read-1k-5000-o1 | native | pass |
| q2 | read-1k-5000-o1 | distributed o1 | pass |
| q2 | read-1k-5000-o2 | native | pass |
| q2 | read-1k-5000-o2 | distributed o2 | pass |
| q5 | put-batch256-c1 | native | pass |
| q5 | put-batch256-c1 | distributed o1 | fail |
| q5 | put-batch256-c16 | native | pass |
| q5 | put-batch256-c16 | distributed o1 | fail |
| q5 | put-batch256-c4 | native | pass |
| q5 | put-batch256-c4 | distributed o1 | fail |
| q5 | put-batch256-c8 | native | pass |
| q5 | put-batch256-c8 | distributed o1 | fail |
| q5 | put-batch32-c1 | native | pass |
| q5 | put-batch32-c1 | distributed o1 | pass |
| q5 | put-batch32-c16 | native | pass |
| q5 | put-batch32-c16 | distributed o1 | fail |
| q5 | put-batch32-c4 | native | pass |
| q5 | put-batch32-c4 | distributed o1 | pass |
| q5 | put-batch32-c8 | native | pass |
| q5 | put-batch32-c8 | distributed o1 | pass |
| q6 | replay-k1-o1 | native | pass |
| q6 | replay-k1-o1 | distributed o1 | fail |
| q6 | replay-k4-o1 | native | pass |
| q6 | replay-k4-o1 | distributed o1 | fail |
### Failed cells

| cell | offered calls | succeeded | error/wrong-value | first failure point |
|---|---|---|---|---|
| put-batch32-c16 | 15,466 | 9,501 | 5,965 | measurement end boundary. Unexplained: the offered count exceeds the planned 14,570 calls (8192 + 128 + 6250), so the client retried errored calls or the budget was not the planned one; no cause is claimed |
| put-batch256-c1 | 8,320 | 8,283 | 37 | measurement start boundary (preload and warm-up complete) |
| put-batch256-c4 | 8,320 | 8,293 | 27 | measurement start boundary (preload and warm-up complete) |
| put-batch256-c8 | 9,101 | 8,772 | 329 | measurement end boundary |
| put-batch256-c16 | 9,101 | 8,778 | 323 | measurement end boundary |
| replay-k1-o1 | not counted (replay) | | | measurement, sequence 13,621 |
| replay-k4-o1 | not counted (replay) | | | preload/measurement, sequence 4,642 |

Passing distributed write-shape cells: `put-batch32-c1`, `-c4`, `-c8`. The
same cells pass on native (8 of 8), so the difference is the live leased route,
not the batch shape itself.

### Batch-width bisect

A separate four-cell chunk on the same route, keys 4096, 512 warm-up calls,
1024 measurement calls, one owner:

| batch members | status | first error |
|---|---|---|
| 32 | pass | |
| 64 | pass | |
| 128 | pass | |
| 256 | fail | `leased write failed, errno 5` at sequence 4165 = 4096 preload puts + 69 warm-up calls; 4157 of 4608 offered calls succeeded |

So a 256-member frame fails early and reproducibly at small volume, while 32 to
128 pass 1024 calls. The mainnet replay's 519-member complete batches fail the
same way; the full-size `put_batch32` cell also failed once after about 9,500
calls, so the defect is not limited to 256 at larger volume.

## Defects found

1. **Engine: wide leased complete-batch writes fail with `EIO` (open).**
   A distributed `put_batch` cell fails with
   `live_group: leased write failed, errno 5`; the coordinator then requires
   recovery and the case fails at a measurement boundary. Evidence: the five
   failed cells above, the bisect table, and the passing native twins. Native
   is unaffected, so the defect is in the live leased frame path. The bisect
   names 256 members as a reliable trigger at 69 calls; 128 passes 1024 calls.
   The distributed Sui replay fails the same way with the fixture's complete
   batches (up to 519 members), at sequence 13621 (depth 1) and 4642 (depth 4).
   Owner log was not captured (the case failed inside the rehearsal and the
   owner container is torn down); `receipt.json` and `normalized-config.json`
   of the failing cells and of the bisect case are kept under
   `~/th/fr/run1/failed-evidence/` and `~/th/fr/bisect/failed-evidence/` on the
   desktop.
2. **Harness: count-bound cells stated an explicit zero window.**
   `fair_campaign._cell` wrote `measurement_seconds: 0`, which
   `cloud_campaign.make_run_config` refuses (`measurement_seconds requires a
   positive bound`). Fixed: the field is `None` on count-bound cells.
3. **Harness: batch call budgets multiplied the written work.**
   A `put_batch` cell counted one call per 200,000 operations, so a 256-member
   cell wrote 51.2M members (51 GiB) instead of 200,000. Fixed: the call budget
   divides by the batch width; the twin inherits the scaled budget.
4. **Harness: the native runner did not set the runtime library path.**
   The guest-ABI binary needs `libfabric.so.1` from the runtime directory;
   every native cell failed to start with `error while loading shared
   libraries`. Fixed: `native --libs` exports `LD_LIBRARY_PATH` to the client.
5. **Harness: the replay budget was below the desktop minimum window.**
   512 repetitions finished in 3.2 s and the replay refused the run
   (`replay measurement shorter than required minimum`). Fixed: 3072
   repetitions (about 14 s at the measured 111k calls/s).
6. **Harness: resume treated a failed checkpoint as a completed cell.**
   `checkpoint_case` writes a checkpoint for failed cells too; the driver's
   `store_completed` counted them, so the next chunk dropped the following
   cell. Two `put_batch` cells were skipped this way in the first pass and were
   re-run. Fixed: completion reads the checkpoint manifest status.
7. **Harness: the memory poller discovered containers once.**
   Owners start after the coordinator, so later owners were never sampled.
   Fixed: the poller rescans until all six containers are found.
8. **Harness: the clean command used container-absolute paths.**
   `/var/lib/th-reh` is mounted at `/w`; the removal silently removed nothing.
   Fixed: it removes `/w/reh-<tag>`.
9. **Harness: the driver prepared a cell twice.**
   The prepared job was written to the jobs file and prepared again by the
   rehearsal, doubling the case-id prefix. Fixed: the driver computes the
   expected id but writes the unprepared job.

### Open profile defect (cloud, not this run)

`cloud_campaign.make_run_config`'s replay branch hardcodes 4096 repetitions and
a 15 s minimum (`experiments/kv-comparison/cloud_campaign.py:3636-3637`) and
ignores the job's replay window. The cloud profile states `replay_seconds: 60`,
so a cloud distributed replay and its native twin (which reads the job) would
differ in `minimum_measurement_seconds` and fail the twin-parity check. The
desktop profile uses 4096 and 15 for both, so it is not affected.

## Cells that could not run

None. All 278 cells of the desktop profile ran at least once; 271 passed and 7
distributed cells (5 `put_batch`, 2 Sui replay) failed for the engine defect
above.

## Harness changes on this branch

- `experiments/gcp-rdma/rehearse_kv.py`: CPU-set and disk-write caps on the
  driver and every fleet container (`TH_REHEARSAL_CPUSET`,
  `TH_REHEARSAL_WRITE_BPS`), coordinator quota and container-memory control
  (`TH_REHEARSAL_COORDINATOR_CPUS`), forwarding of the rehearsal environment
  into the driver, source revision and digest from the environment (the
  rsynced tree has no `.git`), original-error preservation in the qualification
  cleanup, a local-only owner count of 1, 2 or 5 under
  `TH_LOCAL_UNREVIEWED_CELLS=1`, and a qualification probe forced to a
  synthetic count-bound read cell so a replay cell in the first position does
  not bind the probe owners to the replay layout. The container memory
  budgets stay at the campaign's values (4 GiB coordinator, 900 MiB owner);
  the wide leased frame fix raises the coordinator automatically when a chunk
  holds a replay cell, and that rule is the single owner of the value.
- `experiments/kv-comparison/cloud_campaign.py`: the local guard in
  `validate_focused_job` and in `active_owner_count`; the paid-fleet admission
  is unchanged.
- `experiments/kv-comparison/fair_campaign.py`: owner batch limits for the
  `put_batch` cells, a call budget scaled by the batch width, native WAL
  geometry from the cell (the replay fixture uses the small geometry), no
  explicit zero measurement window on count-bound cells, and distributed Sui
  replay cells with the campaign's replay job fields (`repetitions`,
  `minimum_measurement_seconds`, `replay_node_db_id`, `measurement_sizing`).
- `experiments/kv-comparison/fair_rehearsal.py`: the desktop runner and
  validator, including the incremental `validate --only` merge, the refusal to
  overwrite an existing `validation.json` without `--replace`, the newest-chunk
  evidence rule, the row-set assertion against `cells.json`, cgroup
  `anon`/`file`/`kernel` peaks with `memory.events` counters, and
  `TH_REHEARSAL_DRIVER_WORK` so the store reader follows the driver's work
  root, and a fail-fast check when the chunk's store is not there, so a wrong
  root cannot turn into a family of dropped cells.
- `experiments/kv-comparison/put_profile_cells.py`,
  `put_profile_native.py`, `put_profile_analyze.py` and
  `put_profile_tables.py`: the put-latency decomposition scripts of the
  local route, ported unchanged.
- Tests: `test_fair_rehearsal.py`, `test_rehearse_kv_owner_count.py`, plus
  additions to `test_fair_campaign.py` and `test_multi_owner.py`.

## Data hygiene

The rehearsal stores under `/var/lib/th-reh/reh-fr*` were removed after their
checkpoint contents were reduced to analysis outputs, and the extracted
distributed case directories and the per-cell `samples.csv` files were deleted.
Kept: `~/th/fr/run1/` (`cells.json`, chunk metadata and logs, per-chunk memory
peaks, `validation.json`, `cells.csv`, `cell-metrics.json`, `series/`, native
summary/manifest/evidence artifacts, `failed-evidence/`) and
`~/th/fr/bisect/` (chunk logs and the failing case evidence), 33 MB and 1.2 MB.
Desktop root free space was 159 GiB at the end, with no container, dummy link
or rehearsal scope left behind.
