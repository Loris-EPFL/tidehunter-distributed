# Sui TPS on distributed TideHunter - local four-validator harness

This directory runs the shape of the paper's Sui case study (validators under
sustained artificial transaction load, reporting transaction latency,
settlement finality, sustained TPS, disk read/write throughput and CPU) on a
single workstation, at a LOCAL scale. It is the local gate before any cloud
cluster; it is not a reproduction of the paper's 6,000/8,500 TPS figures.

One `sui-node` binary runs both placements; only the environment differs:

| mode | `SUI_SHARDED_WAL_CONFIG` | storage |
|---|---|---|
| `native` | `{"root": "<db>/live", "databases": {}}` | every Tidehunter store local |
| `mixed` | `{"root": "<db>/live", "databases": {"store/perpetual": ..., "checkpoints": ...}}` | those two stores remote, everything else local |

`mixed` gives each validator one owner slot and runs each remote database as
its own `kv-research --experimental-storage-node` process, because the existing
`sui-checkpoint` provisioning path gives every owner process one database.
That is eight owner processes for a full four-validator run: one owner per
database, which keeps the local arm at RF1 like the native arm instead of
silently adding replication. Per-epoch stores
(`store/epoch_N`), the committee store, the consensus store, the JSON-RPC index
and the RPC store stay native and colocated with their coordinator.

The remote stores' coordinator documents use the single main-line recovery
contract: native CRC-prefix recovery. No recovery or durability tier key is
written into `config.json`.

## Files

| file | content |
|---|---|
| `plan.py` | pure plan: genesis argv, port blocks, config patches, per-validator env, owner assignment, phases, stress argv, `plan_text` |
| `metrics.py` | Prometheus text parser, histogram/quantile/interval arithmetic, `stress` report and stats parsing, `/proc` resource deltas |
| `report.py` | `results.json` and `report.md` assembly, host gate, per-store tables |
| `compare.py` | one native-vs-mixed comparison from two `results.json` documents |
| `run.py` | orchestrator: genesis, optional schema export and owner provisioning, node startup, load phases, teardown, artifacts |
| `chain.py` | one validator chain with a restart, then full nodes replaying it from empty; `--audit` compares both stores table by table |
| `restart.py` | restart time of a validator after load (SIGTERM, SIGKILL); `--remove-port` breaks one owner port on purpose |
| `analyze.py` | store commit and read latencies from the full metric scrapes |
| `test_*.py` | unit tests over the pure half, the local process lifecycle, the dry run and the arm comparison |
| `fixtures/` | saved Sui Prometheus text, `stress` report and stats documents |

Reused unchanged from `experiments/sui-checkpoint`: `deployment.prepare` (the
RF1 per-database config/launch protocol), `proc_sampler` (`/proc/<pid>/io`,
`/proc/<pid>/status`, `/sys/block/*/stat` in 1 s samples), `disk_collector`
(coordinator and owner-side file inventory), and `owner_lifecycle` (stop
marker, exact-owned configfs cleanup).

## Binary contract

`--bin-dir` must contain, or the explicit flags must name:

```
sui            # genesis, keytool
sui-node       # sharded-wal + per-namespace native fallback, USE_TIDEHUNTER=1
stress         # sui-benchmark, same features
storage-node   # kv-research --features test-utils, mixed mode only
```

The run records the `sui-node` sha256 in `results.json`; compare the native and
mixed documents to prove the same binary was measured.

## Commands

Dry run - prints every process, port, namespace, owner and phase without
creating a genesis or starting anything:

```bash
python3 experiments/sui-tps/run.py --mode mixed --dry-run --bin-dir /path/to/bin
python3 experiments/sui-tps/run.py --mode mixed --dry-run --bin-dir /path/to/bin --json
```

Native, the paper profile at a local base: two phases at 120 and 170 TPS
(the 6,000:8,500 ratio), five minutes each, transfer-object mix:

```bash
python3 experiments/sui-tps/run.py \
  --mode native --bin-dir /path/to/bin \
  --target-base 120 --phase-seconds 300 --mix transfer \
  --sui-commit <sha> --engine-snapshot <rev>
```

`--target-base 6000` gives the cloud profile (6,000 then 8,500 TPS) from the
same function; `--targets` overrides both phases explicitly.

Both arms of a comparison should share one genesis (same committee, keys and
genesis objects). The first run keeps `genesis/` in its artifacts; pass it to
the second arm:

```bash
python3 experiments/sui-tps/run.py --mode native --bin-dir "$BIN" \
  --target-base 120 --phase-seconds 300 --workdir .../runs/native-...
python3 experiments/sui-tps/run.py --mode mixed --root --bin-dir "$BIN" \
  --genesis-from .../runs/native-... \
  --target-base 120 --phase-seconds 300 --workdir .../runs/mixed-...
```

The two runs are sequential: they reuse the same validator network addresses
and ports.

Mixed (needs the Sui fork's per-namespace placement change, root for NVMe-oF,
and the machine-wide rehearsal lock):

```bash
python3 experiments/sui-tps/run.py \
  --mode mixed --root --bin-dir /path/to/bin \
  --target-base 120 --phase-seconds 300 --mix shared-counter \
  --sui-commit <sha> --engine-snapshot <rev>
```

Useful flags: `--warmup-seconds`/`--warmup-tps`, `--in-flight-ratio`,
`--workers`, `--client-threads`, `--server-threads`,
`--coordinator-cache-mib`, `--use-fullnode` (submit through the fullnode
instead of the validators), `--sync-writes`, `--keep-data`,
`--allow-unlocked` (mixed on a dedicated host only).

The load profile is the paper's two-phase shape: 6,000 TPS then 8,500 TPS
(ratio 1.4167), held long. The local default is the same ratio at base 120
(120 then 170 TPS); `--target-base 6000` selects the cloud profile. Every
chosen parameter (mix weights per phase, target and target per client, client
process count, in-flight ratio, workers, threads, durations), the Sui commit,
the engine snapshot, the machine profile and the `sui-node` sha256 are written
into `results.json`, `run.json` and the report header.

One run per machine: the port block (29300-29750) and the kernel NVMe-oF
target windows are fixed, so a second harness or a second benchmark on the same
host will collide. Mixed mode additionally takes the machine-wide rehearsal
lock for the whole run.

`--committee-size 1` builds the one-validator local net from the same plan:
one genesis validator, one `sui-node`, one owner per remote namespace (two in
mixed) and the same fullnode/stress profile. Use it when four validators plus a
fullnode no longer fit the host; keep the four-validator run as functional
evidence and report both. The fullnode stays because `sui-benchmark` builds a
`FullNodeProxy` and passes a reconfiguration RPC URL to
`LocalValidatorAggregatorProxy::from_genesis` even when execution goes to the
validators.

Mixed startup is staggered: validator-N reaches its metrics readiness (remote
databases provisioned and open) before validator-N+1 starts. Provisioning a new
remote database makes each owner preallocate its 1 GiB WAL and export a live
target; four coordinators doing that simultaneously on one workstation disk
stretch a provisioning exchange past the engine's 120 s static limit even
though one validator alone is far below it. Each cloud validator provisions on
its own host, so the staggered local order measures the same per-validator
cost without the shared-disk artifact. Native startup is not staggered.

`--root` runs nodes and owners through the same privileged-nsenter wrapper the
local KV rehearsal uses (`docker run --privileged --network=host --pid=host
--cgroupns=host ... nsenter --target 1 --mount --root --wd --`). Native mode
needs neither root nor Docker. Mixed mode takes a blocking `flock` on
`/var/lib/th-reh/.kv-rehearsal.lock` for the whole run. nvmet port IDs are
global to the host and other harnesses use them: this one keeps to port IDs
9000-12999 (services 12420-16419) and removes only objects reached from those
ports. Owner state lives below `/var/lib/th-reh/ext4/sui-validator`; put
`--workdir` on the same filesystem. Owners use the engine defaults (10 GiB WAL
files) and the coordinator read cache is off by default.

## What is measured

* Client: `stress` `/metrics` counters and `latency_s` histogram, sampled at
  1 s, reduced to the phase window that starts at the first submitted
  transaction. TPS, submitted rate, error fraction, mean and max in-flight,
  and the final `Benchmark Report:` + `--benchmark-stats-path` JSON.
* Node: `transaction_driver_settlement_finality_latency` (per `tx_type`,
  summed for the phase), `last_executed_checkpoint_age_ms` (Mysten 60 s
  sliding window, `pct` gauges), `last_executed_checkpoint`,
  `checkpoint_exec_sync_tps`, and every `tidehunter_*` adapter/shard gauge.
* Resources: per process CPU seconds, RSS/HWM, `/proc/<pid>/io` read/write
  bytes at 1 s; per-host `/sys/block/*/stat` device read/write bytes. A root
  run reads root-owned `/proc/<pid>/{stat,status,io}` through one persistent
  privileged container (one request per sample), because `/proc/<pid>/io` is
  root-only; without it the mixed arm reports every node as exited with zero
  bytes. Container `memory.current`/`memory.peak` are read from cgroup v2 for
  every role.
* Host saturation at 1 s: per-core busy fraction, load average, `MemAvailable`,
  swap pages in/out, `/proc/pressure/{cpu,memory,io}` (some and full avg10),
  per-device utilisation and await, and loopback rx/tx. Every phase carries a
  gate: sustained swap-out, memory PSI some avg10 > 5 %, cpu PSI some avg10
  > 20 %, `MemAvailable` < 2 GiB or CPU > 85 % of all threads marks the phase
  INVALID and the report prints the numbers either way.
* Disk inventory (`disk_collector`) of the coordinator and owner directories
  at the end of each mixed phase.

Latency is reported twice: interpolated p50/p90/p99 and the raw Prometheus
bucket intervals, so the scrape resolution is visible. A p99 that lands in the
open `+Inf` bucket is marked as a lower bound. Mean in-flight is printed next
to every rate.

## Artifacts

`scratch/SuiTps/runs/<mode>-<timestamp>/`:

```
plan.json, plan.txt, run.json
logs/                    process logs, per-phase stress logs, stats JSON, genesis log
data/genesis/            network.yaml, genesis.blob, patched validator/fullnode configs
genesis/                 copy of the patched network/validator/fullnode configs and genesis.blob
data/validator-N/        coordinator DBs (deleted after the run unless --keep-data)
deploy/validator-N/      mixed: config.json, nodes.json, TLS and owner launch files
schema/                  native shape export used to provision the owners
results.json, report.md
```

Bulk DB/WAL data (validator databases and owner `storage/` trees) is deleted
unless `--keep-data`; logs, plans, scrapes, the patched genesis tree and the
report are kept.

## Interpretation guards

* LOCAL label: one workstation, loopback NVMe-oF, no cluster placement. Rates
  are offered rate and achieved rate on this host only.
* A native and a mixed arm must use the same `sui-node` sha256; the run
  documents carry it.
* `native` is not a separate build: the sharded-wal binary with an
  empty-database document. A `typed-store/tidehunter`-only build would be a
  different binary and is not used as the baseline.
* Percentiles interpolate inside a bucket; the interval table is the raw data.
* Per-device bytes include every process on the machine (the host sampler is
  machine-wide); per-process `/proc/<pid>/io` is the attributed number.
* The local short hold (two phases of five minutes at 120/170 TPS) exercises
  correctness and the telemetry path, not the throughput ceiling; the paper
  holds 6,000 TPS and then 8,500 TPS for hours at 150-machine scale.

## Tests

```bash
cd experiments/sui-tps
python3 -m unittest discover -s . -p 'test_*.py'
```

The dry-run test invokes `run.py --mode mixed --dry-run` and checks the text
and JSON plans (four validators, two namespaces, 8 owners, the two-phase
profile) without opening a process.
