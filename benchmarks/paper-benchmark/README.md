# paper-benchmark

The Tidehunter paper's stress client (A. Chursin et al., arXiv:2602.01873v2),
vendored from MystenLabs/tidehunter branch `paper-experiments`, commit
`7e31b7fd`:

| Upstream path | This crate |
|---|---|
| `benchmarks/benchmark/src/*` | `src/*` |
| `benchmarks/benchmark/src/storage/*` | `src/storage/*` |
| `scripts/generate_target_configs/src/main.rs` | `generator/src/main.rs` |

License and copyright are Mysten Labs' (`LICENSE` at the workspace root,
Apache-2.0). The key/value generation, phase structure, measurement and log
lines are unchanged; every edit is listed below.

## Adaptations

1. **Names.** Package `paper-benchmark`, binary `paper-benchmark`. The
   workspace already has a `benchmark` package (`benchmarks/benchmark`, the
   pre-paper baseline the orchestrator builds) and a
   `generate_target_configs` package; two workspace packages cannot share a
   name. Generator: package `paper-benchmark-generator`, binary
   `generate-target-configs`.
2. **Generator import.** `benchmark::configs` → `paper_benchmark::configs`
   (same crate under its new name).
3. **No `Db::open_with_timings`.** This workspace's `tidehunter` revision has
   no `RecoveryTimings` and no phased open. `TidehunterStorage::open` calls
   `Db::open` and the driver times that call; `--measure-open` prints
   `RECOVERY: total_ms=<n>` and omits the phase breakdown instead of printing
   zeros. Effect: Table 4's phase decomposition is unavailable; the fill and
   mixed phases and every other log line are unaffected.
4. **`KeyShape::new_single_config` returns the shape only** (upstream returns
   `(KeyShape, KeySpace)`). The driver takes the `root` keyspace handle from
   `Db::single_ks()` after open. No behavior change: one `root` keyspace.
5. **`num_replay_threads` absent.** The generator's
   `DiagnosticCrashSingleThreadReplay` no longer sets it. Effect: that
   diagnostic mode runs with the revision's replay threading; its cells are
   otherwise identical.
6. **RocksDB/BlobDB behind `rocksdb-backends`** (non-default feature). The
   code is vendored unchanged; `librocksdb-sys` is a long C++ build, and the
   paper comparison in this workspace is Tidehunter-vs-distributed. Selecting
   `--backend rocks|blobdb` without the feature exits with a message.
7. **Generator tests** moved from an inline `mod tests` to
   `generator/src/tests.rs` (repository test-layout rule); bodies unchanged.
8. **New backend `Dist`** (`--backend dist` + `--distributed-config`), plus
   `StressClientParameters::distributed_config`. Not upstream. The native
   paths are untouched. See below.
9. **Batched calls (not upstream).** `--write-batch-size k` and
   `--read-batch-size k` (default 1, range 1..=256; same YAML fields) make
   each measured read/write call carry `k` distinct keys. Write batches use
   native `Db::write_batch` / distributed `SuiDb::write_batch`; read batches
   use one distributed multi-key read and `k` sequential native `Db::get`s
   (`read_strategy=native_sequential_get`). The fill/write phase keeps its
   total key set (`writes * write_threads`) and processes consecutive
   positions in batches of up to `k`. `read-batch-size > 1` requires
   `read_mode: get`. Distributed runs parse the owner limits at open, print
   `FRAME_CAP max_frame_bytes=... max_write_batch_size=...`, and refuse an
   oversized write batch before any phase. Every `RAW phase=...` line keeps
   its existing prefix and adds `keys`, `write_batch_size`, `read_batch_size`,
   `calls_per_second`, `keys_per_second`, per-call latency percentiles,
   `read_strategy`, and (distributed) leased-window occupancy
   `leased_write_window`, `leased_window_bound`,
   `leased_window_frames_mean`, `leased_window_frames_max`,
   `leased_window_samples`. A per-workload `external_remote_config.live_nvme.leased_write_window`
   override in the prepared document reaches the live client on `--reuse`
   without a client flag.

Nothing else differs: CLI flags, YAML schema, defaults, key layout, RNG seeds,
phase logic, measurement, percentiles, `tldr.txt`/`report.txt`, and every
`report!` line that the paper's parser reads.

Log-format parity was checked mechanically against upstream `main.rs`: every
upstream `report!` format string is present unchanged except the RECOVERY
phase breakdown (adaptation 3). The only added lines are the distributed
context lines (`Distributed ...`, coordinator snapshot cadence) and the
refusal messages, so the paper's parser reads both backends' runs.

## Running natively

```sh
paper-benchmark --parameters-path <config.yml> --db-path <dir>   # fill + mixed
paper-benchmark --parameters-path <config.yml> --reuse <dir> --read-mode exists
paper-benchmark --parameters-path <config.yml> --reuse <dir> --read-mode lt
```

`--write-threads` and `--writes` must match the fill on a `--reuse` run: the
global position mapping is `pos * write_threads + thread`.

Batched calls: pass `--write-batch-size k` and/or `--read-batch-size k`
(1..=256; default 1 keeps the single-key paths). With `--write-batch-size k`,
each write in the fill and mixed phases is one batch of `k` keys (fresh
sequential keys in the fill, `k` distinct existing keys for overwrites using
the single-write range rule, or `k` fresh/delete keys in the mixed ratio
branches). With `--read-batch-size k` (`read_mode: get`), each read is one
multi-key call over `k` distinct existing keys. Distributed rows print
`FRAME_CAP` with the parsed owner bounds; a write batch above them exits
before the fill/mixed run with the maximum admitted `k` for the configured
value size.

## Local smoke (executed 2026-12-01, laptop, debug build)

Config (`smoke/local-laptop-2026-12-01/config.yml`): 1 KiB values, 32-byte
keys, `writes = 28244` per thread (`36 x 28244 x 1056 = 1.003 GiB` of
key+value bytes), 36 write threads, 36 mixed threads, 30 s mixed, 50 % reads,
Zipf 0, `Uniform` layout, snapshot on. WAL geometry scaled for the 31 GB
laptop: `frag_size = 64 MiB`, `wal_file_size = 1 GiB`, `max_maps = 128`,
`max_dirty_keys = 1024`, `num_flusher_threads = 12` (the paper uses
`frag_size = 1 GiB`, `wal_file_size = 10 GiB`, `max_maps = 64/128`, same
`max_dirty_keys`/flusher threads). Debug build: **relative only, not
paper-comparable** (the whole database is page-cache resident).

| run | line |
|---|---|
| fill | `Write test done in 5.493792472s: 185.00K writes/s, 180Mb/sec` |
| Get | `Latency(mcs): p50: 16..=16, p90: 28..=28, p99: 2091..=2091, p99.9: 5621..=5621, p99.99: 15590..=15591, p99.999: 27904..=27907` |
| Get | `Mixed test done in 30.018881707s: 191.00K ops/s, 187Mb/sec` |
| Exists | `Latency(mcs): p50: 12..=12, p90: 31..=31, p99: 2154..=2154, p99.9: 5873..=5873, p99.99: 19696..=19699, p99.999: 40520..=40527` |
| Exists | `Mixed test done in 30.029052128s: 187.00K ops/s, 183Mb/sec` |
| Lt(1) | `Latency(mcs): p50: 21..=21, p90: 48..=48, p99: 4710..=4710, p99.9: 19532..=19535, p99.99: 44920..=44927, p99.999: 113376..=113391` |
| Lt(1) | `Mixed test done in 30.049261286s: 129.00K ops/s, 126Mb/sec` |

`Storage used`: 1.4 Gb after the fill, 4.3 Gb before the Exists phase, 7.1 Gb
before the Lt phase (each reuse run writes during its 50 % write half; the
paper runs one fill and one measured phase per cell). Full logs are in
`smoke/local-laptop-2026-12-01/`. The fill plus both reuses used < 7.5 GiB on
disk and the directory was deleted afterwards.

That table is the quiet-host run. `run-final-get.log` is the same fill+Get
with the final binary while other 8-thread test suites ran on the same
machine: 81.00K writes/s and 129.00K ops/s, with p99.9 at 98 ms instead of
5.6 ms. Local numbers move with host load; use them for function and relative
shape only.

Reopen latency: the Lt run replayed the Exists run's 2.8 GB of WAL before its
own mixed phase, about 90 s in a debug build. A clean cell (fill then one
measured phase) does not pay this.

## Local five-owner distributed run (executed 2026-12-02)

`smoke/local-laptop-dist-2026-12-02/` is the first `--backend dist` run of this
driver: five loopback kernel NVMe/TCP owners, paper geometry (1 GiB − 4 KiB
owner fragments, `native` tier), 3.96 M keys, release binaries built in the
glibc 2.34 image. It records the driver's report lines, mean in-flight,
host saturation, owner receipts and the two distributed failures found (Lt
open, and intermittent `remote operation deadline expired`). Read its README
before a cloud cell: the local numbers are not paper-comparable.

## Fairness: native vs distributed

Same driver, same config object; only the storage adapter differs.

| row | native | distributed | why |
|---|---|---|---|
| threads, writes, value/key size, layout, read mode, zipf, ratios, durations, RNG seeds | identical (same code) | identical (same code) | one binary, one config |
| key shape (key length, mutex count, cells per mutex, layout key type) | `paper_key_shape` | same `paper_key_shape` | same shape object, no synthetic distributed shape |
| fill data | driver writes it | driver writes it | no preload |
| `frag_size`, `max_maps`, `max_index_maps`, `l0_max_entries` (index rows) | `db_parameters` | `RemoteDatabaseConfig::with_native_index(db_parameters)` | coordinator index geometry is derived from the driver's own rows, not re-typed |
| `max_dirty_keys`, `num_flusher_threads`, `snapshot_written_bytes`, `snapshot_unload_threshold`, `unload_jitter_pct`, `relocation_max_reclaim_pct` | `db_parameters` | same rows through `with_native_index` | one mapping, no duplicated table |
| owner value/WAL geometry | `db_parameters.frag_size`, `wal_file_size` | owner `storage.fragment_bytes`/`wal_file_bytes` in the prepared `remote.json` | owner geometry is provisioned by the prepare tool before any open, so it cannot be set by the client config; it is recorded in the effective-configuration evidence |
| snapshot control | `start_periodic_snapshot` unless `--no-snapshot` | coordinator policy from the index rows; `--no-snapshot` is refused | no equivalent switch, so no silent no-op |
| acknowledgement contract | reply at page cache | prepared case must declare `durability_tier: native` (owner page cache); another tier is refused | never mix tiers; the tier is also evidence from the prepared case, and the log prints the contract |
| live visibility and recovery contract | single-host visibility and recovery | prepared case defaults to `visibility: native` and `recovery: native`; an explicit `global_prefix` or `committed_witness` arm is accepted and printed | the default is the single-host contract; an opt-in arm is a labelled contract change, never a silent one |
| measured fields | `Write test done`, `Mixed test done`, `Latency(mcs)` | identical lines; only `Periodic snapshot`/`Distributed ...` context lines differ | same parser |
| Prometheus | `db="tidehunter"` | `db="tidehunter-distributed"` | distinguishes scrapes; the log lines carry no db name |
| `Storage used` | whole DB dir | coordinator dir only (owner bytes are not visible to the driver) | reported as-is, labelled here |

Refused for `dist` because no equivalent exists: `bloom_filter_rate`/`count`,
`epoch_budget_bytes`, `relocation`, `no_snapshot`, `--measure-open`.

## Running against the prepared distributed case

The driver consumes the same prepared case document the kv-research CLI reads
(`experiments/kv-comparison/cloud_controller.py` writes it):
`<case>/config.json`, `{"backend": {"options": {...}}}`, or the `options`
object itself. The open path is kv-research's reviewed one
(`kv_research::backends::tidehunter::open_with_native_index`), including owner
receipts, durability tier and evidence; only the key shape and the index rows
are supplied by the driver.

1. Prepare and start a case (perflab / cloud controller), e.g. a 5-owner
   loopback NVMe-oF cell. The case directory holds `config.json`, the
   owner receipts and `database/` (the coordinator directory).
2. Run the driver with the same flags as the native side:

```sh
paper-benchmark --backend dist \
  --distributed-config <case>/config.json \
  --db-path <case>/database \
  --parameters-path <paper-config.yml>        # fill + measured phase
paper-benchmark --backend dist \
  --distributed-config <case>/config.json \
  --db-path <case>/database --reuse <case>/database --read-mode exists
```

3. `--db-path` must name the coordinator directory inside the prepared
   document; the driver compares the two absolute paths and refuses a
   mismatch, because `Storage used` measures that directory.
4. The distributed case's `visibility` and `recovery` keys (run options first,
   then the prepared `external_remote_config`, else `native`) are validated
   before the open and printed in the `Distributed contract modes:` report line
   and the effective-configuration JSON. Native means a write is visible when
   its own batch is inserted (no cross-owner prefix) and recovery replays every
   CRC-valid owner WAL frame; `global_prefix`/`committed_witness` are opt-in.
5. The distributed case must be a fresh coordinator directory for a fill. A
   reopen needs the same shape and the same index rows, which this driver
   derives from the same config. The coordinator records the keyspace shape
   at its provisioning open and refuses a reopen with another shape, so a
   `database/` directory that kv-research already opened (synthetic 16-mutex
   shape) is not reusable for a paper run: prepare a case and let the paper
   driver perform the provisioning open.

Key shape: the native backend's shape (`root`, 32-byte keys, `131072` cells,
`KeyType::uniform(1)`, `IndexFormatType::Uniform(744)`, unloaded iterator) is
passed to the coordinator unchanged. The hybrid index deserializes each cell
with the keyspace's own index format, so the uniform window is the native one;
the only distributed-side checks are `HybridIndexConfig`'s
(fragment/file divisibility, non-zero flusher threads, `WalBased` relocation).
No shape row had to be changed for the distributed backend.

Local nvmet work is not run by this crate's tests: it needs the rehearsal
lock and an empty-target preflight.

## Generator

```sh
cargo run -p paper-benchmark-generator -- main-benchmark
```

writes `orchestrator/assets/target_configs.yml` exactly as upstream does.
