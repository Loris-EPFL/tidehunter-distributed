# Handoff: GenericDb (wave3/70-generic-distributed-db)

Date written: 2026-12-07 (session may end; a fresh agent continues from this note).
Status: **investigation done, no code edits made yet.** No commits. No desktop state owned (no rsync, no chk runs, no jobs queued).

## Goal

Follow upstream MystenLabs/tidehunter packaging: core crate has no application-specific code; Sui glue lives in the Sui repo. Approved design (clean cutover, no aliases/re-exports of old names):

1. Rename module `tidehunter::distributed::sui` (tidehunter/src/distributed/sui.rs + sui/*) to `tidehunter::distributed::db`; add `pub use db::{Db, DbIterator};` in distributed/mod.rs so callers write `tidehunter::distributed::Db`. Rename Sui-named items inside (sui_adapter_tests, sui_timing_metrics_tests, doc "Explicit Sui adapter" -> neutral "native-or-remote database handle"). Behaviour identical. Metric names/Prometheus labels: keep if external contracts (grep scratch/PerfLab/perflab.py and experiments/); report renames.
2. kv_capture env var `SUI_TH_KV_CAPTURE_DIR` -> `TH_KV_CAPTURE_DIR`; docs neutral; update readers.
3. Core defaults neutral: `tidehunter/src/distributed/hybrid/config.rs` `HybridIndexConfig::default()` currently = Sui production values; `remote_db.rs` ~467-469 doc says absent index means Sui production values. Make defaults = native `Config::default()` rows. Callers that depended on Sui values set them explicitly: (a) Sui fork tidehunter_util.rs remote path passes Sui config from `thdb_config` when the document omits `index`; (b) benchmarks/kv-research + paper-benchmark keep same config via explicit `sui_profile()` constructor in the benchmark crate + test asserting field-by-field equality with the former defaults.
4. Update all users: benchmarks/kv-research, benchmarks/paper-benchmark/src/storage/distributed.rs, tests, docs (grep `distributed::sui` and `SUI_TH_` excluding scratch/). Sui fork: replace `tidehunter::distributed::sui::{Db,DbIterator}` imports with `tidehunter::distributed::{Db, DbIterator}`; do NOT change the fork's tidehunter git rev pin (parent bumps after push); note needed bump in report.
5. Checks on desktop: rsync worktree (exclude target, .git) to desktop `~/th/src/generic-db`, then `~/th/chk.sh generic-db <tag> distributed`. chk.sh covers tidehunter clippy (4 configs) + kv-research clippy + lib tests with filter `distributed`; it does NOT cover paper-benchmark or fmt — run those separately on desktop (`cargo +1.90 fmt --all -- --check`, build paper-benchmark). `python3 -B .github/scripts/checks.py test-layout` must be rc=0 (runs on laptop, pure python; baseline .github/scripts/test-layout-baseline.txt has ZERO data lines: any inline test in a production file fails). Sui fork cannot build on laptop; report exact diff for parent to build on desktop.

Acceptance: no `sui` module or Sui-specific default left in tidehunter/src (motivation comments may stay if neutral wording impossible; list them); kv-research/paper-benchmark configs unchanged (test); all checks rc=0. Return: file list, renamed public items, Sui fork diff summary, metric-name decisions, chk tag.

## Locations

- Core worktree: `/home/hybr1d/Desktop/PDM/TideHunter/scratch/Wave3/generic-db`, branch `wave3/70-generic-distributed-db`, base wave3/64 `6dda7055`. Laptop has NO cargo; edits only here.
- Sui fork worktree: `/home/hybr1d/Desktop/PDM/TideHunter/scratch/SuiTps/sui-wt`, branch `tps/10-live-metrics-concurrent-open` @ `36b83ef1` (clean). CREATE branch `tps/11-generic-distributed-db` from it for Sui-side edits. Git-only (cannot build on laptop).
- Desktop check: `ssh -i /home/hybr1d/cachy_os -o ControlPath=none hybr1d@192.168.1.3`, script `~/th/chk.sh <name> <tag> <filters...>` (clippy 4 configs, then `cargo +1.90 test --locked -p tidehunter --features experimental-distributed,test-utils,test_methods --lib <filter> -- --skip k_inline_reads_share_one_lane_without_the_worker`, then kv-research clippy). Logs at `~/th/logs/<tag>-*.log`.
- **DESKTOP HOLD (from parent 2026-12-07):** kernel corrupted (BUG: Bad page state, 79 NVMe-oF Read Internal Errors) after parent's idle_poll_period change; do NOT start desktop measurements/long builds until parent says rebooted + dmesg clean. Results measured after 00:43 void. Laptop-side code work continues.

## Sibling coordination (from Main)

- KvCacheBench (branch wave3/71-kvcache-bench, worktree scratch/Wave3/kvcache-bench) adds KV-cache workload to benchmarks/kv-research. **My kv-research changes limited to import renames + sui_profile()**; it will message its file list. Do not touch runner.rs/config/workload/report additions beyond renames.
- NudgeSyncer2 owns distributed/tcp/control/durable_poll.rs, tcp/durable_progress.rs, storage.rs, durability/frontier.rs. OwnerPopulate owns wal/mod.rs, wal/mapper.rs, distributed/storage.rs. If renames must touch their files, message them first (`write agent://<name>`).
- Roster also: KVCompare (paper-code-researcher), SuiAB5 (task).

## Key facts gathered (verified by grep/read)

### Core module layout
- `tidehunter/src/distributed/mod.rs` (49 lines): `pub mod sui;` at line 36. Add `pub mod db;` + `pub use db::{Db, DbIterator};`.
- `tidehunter/src/distributed/sui.rs` (2219 lines): header doc "Explicit Sui adapter..."; `pub struct Db` (line 495), `pub enum DbIterator` (2171), `Checkpoint` (~2155), `pub type Result` (39), submodules: coordinator_evidence, drop_cells, iter, `pub(crate) mod kv_capture`, relocation (`pub use relocation::RelocationReceipt` under feature test_methods), `#[cfg(test)] mod marker_tests; mod read_tests;`. Error strings "Sui database still has live owners..." at ~731, ~1835. Uses `lock_metrics::LockClass::SuiWriteGate` at 905, 911.
- `tidehunter/src/distributed/sui/` files: coordinator_evidence.rs, drop_cells.rs, iter.rs, iter_tests.rs, kv_capture.rs, kv_capture/tests.rs, marker_tests.rs, read_tests.rs, relocation.rs, timing_tests.rs.
- `tidehunter/src/distributed/sui/kv_capture.rs`: doc line 4 mentions SUI_TH_KV_CAPTURE_DIR; env read at line 203. Tests: kv_capture/tests.rs:81, remote_db/tests.rs:122. **No readers outside core** (grep over benchmarks/, scripts/, experiments/ found none) — assignment expected op_replay/scripts readers; report this finding.
- Test modules in remote_db referencing `crate::distributed::sui::Db`: authority_lifecycle/tests.rs, concurrent/tests.rs, copy_durable_pass_tests.rs, drop_cells_tests.rs, durable_cut_tests.rs, native_parity_gates_tests.rs (uses `Db as SuiDb`, `Checkpoint`), reduced_key_batch_tests.rs, relocation_copy_cas_tests.rs, relocation_promoted_l1_tests.rs, relocation_tests.rs, retained_generation_counter_tests.rs, retained_generation_tests.rs, schedule_sweep_tests.rs (`Db as SuiDb`), sui_adapter_tests.rs, sui_timing_metrics_tests.rs, tests.rs, value_cache_tests.rs. Declarations `mod sui_adapter_tests;` (remote_db.rs:3464), `mod sui_timing_metrics_tests;` (3487).
- remote_db.rs: `pub use super::hybrid::HybridIndexConfig;` (16); doc at ~467-472 "Absent means Sui's production defaults" for `pub index: HybridIndexConfig` (serde(default)); `with_native_index` (528); `configure_sui_read_cache` (2751) calling `ReadCachePolicy::for_sui_shape` (read_cache.rs:141) — Sui-named items to neutralize (read them first).
- lock_metrics.rs:134-136: `LockClass` variant `SuiWriteGate => "sui_write_gate"`. **Label string is an external contract**: scratch/PerfLab/lockprof-report.py:23,111 lists 'sui_write_gate'; kv-research runner emits `lock_sui_write_gate_*` metric names (SealKV artifact copy shows runner.rs references). Keep the string "sui_write_gate"; renaming the Rust variant is optional churn — decide and report.
- metrics.rs:710 comment "distributed Sui adapter uses it" (McsHistogramRefTimer). cell.rs:15, relocation/mod.rs:801, key_shape.rs:1002 (TODO "remove this allow once Sui upgrades to rust 1.90") are motivation comments.
- hybrid/config.rs (310 lines): `HybridIndexConfig` Default = Sui production values: frag 1GiB, max_maps 8, max_index_maps Some(3), max_dirty_keys 1024, l0 None, snapshot_written 8GiB, snapshot_unload 15GiB/2, jitter 30, flusher 4, promotion 4, direct_io false, sync_flush false, wal_file 10GiB, WalBased, reclaim 100, batch_max None, occupancy 15, metrics true, open_lock 5s, auto_shard None, codec None, compressed None, blob_cache None, blob_min 64MiB. `#[cfg(test)] native_default()` = `from_native(&Config::default())` (line ~127; only user: config/tests.rs:159). `from_native` pub; `to_native_config` pub(crate) neutralizes commit_pool_size=0 etc.
- Native `Config::default()` (tidehunter/src/config.rs:188): frag 128MiB, max_maps 16, max_index_maps None, max_dirty_keys 16K, snapshot_written 128GiB, unload 64GiB, jitter 30, flusher 1, wal 10GiB, WalBased, reclaim 5, occupancy 15, metrics true, promotion 4, open_lock 5s, blob_min 64MiB. Plan: `Default for HybridIndexConfig` = `Self::from_native(&Config::default())`; delete `native_default()`; rewrite config/tests.rs `defaults_are_suis_production_values` and `native_default_is_the_native_config_default_not_suis_values`.
- hybrid/config/tests.rs is a sibling test file (fine). Note kv-research replay/resources.rs:222 uses `HybridIndexConfig::default().frag_size` as fallback; leased_fixture/tests.rs:56 `let production = HybridIndexConfig::default();`.

### Sui fork
- `crates/typed-store/src/tidehunter_util.rs`: line 15 `pub use tidehunter::distributed::sui::Db;`, line 16 `use tidehunter::distributed::sui::DbIterator;`. `thdb_config(metric_conf)` (line 786) resolves Sui native Config from TH_* env + MetricConf (debug: frag 32MiB/max_maps 4/flusher 1; release: 1GiB/8/4; perpetual db_name doubles max_maps and sets index_blob_cache_bytes=2*frag). Remote path: `open_backend` -> `sharded_config()` reads SUI_SHARDED_WAL_CONFIG JSON -> `ShardedWalConfig { root, databases: BTreeMap<String, RemoteDatabaseConfig> }` -> `open_remote_backend(path, shape, remote, metrics)`; `remote.index` comes from document or serde default. **Fork relied on hybrid defaults when document omits `index`** (campaigns forbid stating index: experiments/sui-checkpoint/run.py `external_index_rows_error` rejects documents with an `index` section; native node builds rows from TH_* env). Fix per assignment: when document omits index, fork passes `remote.with_native_index(&thdb_config(metric_conf))`. Presence detection needed (don't clobber stated sections): e.g. record which database names state `index` while parsing the raw JSON. NOTE behavior nuance to report: thdb_config is env/debug-conditional, so coordinator rows become env-aware (and debug builds get 32MiB frag) whereas today they are the fixed defaults; perpetual stores would get max_maps*2 + blob cache. Fork tests in crates/typed-store/src/tidehunter_util/tests.rs reference sharded config — inspect before editing.
- `crates/typed-store/src/rocks/mod.rs`: line 52 `use tidehunter::{distributed::sui::Db as TideHunterDb, key_shape::KeySpace};`, line 1384 `TideHunter(tidehunter::distributed::sui::WriteBatch)`. Check WriteBatch visibility (pub in sui module?) -> new path `tidehunter::distributed::db::WriteBatch` unless design re-exports it (design says only Db, DbIterator).
- Fork pin: `crates/typed-store/Cargo.toml:46` tidehunter git rev `2a2a8b781a1b79d5af17c2a52ad5c2fbdce12004` — DO NOT change; note needed bump in report.
- Fork env vars SUI_TH_READ_PROFILE_LIMIT / SUI_TH_NATIVE_WRITE_PROFILE_LIMIT (tidehunter_util.rs:55,63) are fork-side; assignment item 2 covers only SUI_TH_KV_CAPTURE_DIR — leave fork env names unchanged (report decision).

### Benchmarks
- kv-research files importing `tidehunter::distributed::sui`: adoption_crash.rs:31, backends/tidehunter.rs:47 (sui::Db at 581,635,1142,1328,2099), backends/tidehunter/open_record.rs:13, backends/tidehunter/replay/latency_fixture.rs:50, backends/tidehunter/replay/tests.rs:19, leased_fixture.rs:38, op_replay/arm.rs:22, op_replay/stream.rs:17. Also live_qualification.rs uses `sui::Db` (import via backends module?).
- kv-research config sites: backends/tidehunter.rs:506 deserializes prepared `remote.yaml` into RemoteDatabaseConfig (MUST CHECK whether prepared doc states `index`; if not, apply sui_profile() after deserialize to keep config identical); :862 `open_with_native_index` uses `with_native_index` (explicit, fine); :928 applies override; replay/latency_fixture.rs:243-296 builds config from serde_json doc; replay/resources.rs:222 default frag fallback; leased_fixture/tests.rs:56 production default; adoption_crash.rs:40 remote_config field.
- paper-benchmark/src/storage/distributed.rs:28 `use tidehunter::distributed::sui::Db as SuiDb;` (used at 97,177); header mentions with_native_index — verify it always passes native index explicitly (then no sui_profile needed there; report).
- kv-research tests dir layout: sibling test files (e.g. leased_fixture/tests.rs). New sui_profile() test must live in a sibling test file (baseline has zero inline-test entries).

### Docs / experiments
- `docs/research/PER-OWNER-VISIBILITY-DESIGN-2026-12-02.md` mentions distributed::sui (update path refs).
- `docs/distributed/ARCHITECTURE.md`:51 mentions with_native_index; :465 mentions thdb_config — update wording about defaults being Sui production values.
- `experiments/sui-checkpoint/run.py`: MANAGED_ENV/ENGINE_PREFIXES include SUI_TH_READ_PROFILE_LIMIT, SUI_TH_NATIVE_WRITE_PROFILE_LIMIT (fork-side, unchanged); env filter keeps TH_*, SUI_TH_* prefixes — TH_KV_CAPTURE_DIR rename does not affect run.py (no references found). README.md:1038 mentions SUI_TH_READ_PROFILE_LIMIT (fork-side).
- Other SUI_TH_ hits repo-wide: only fork + experiments fork-side vars; core hit is kv_capture only.

## Design decisions made (this session)

1. Neutral default = `HybridIndexConfig::default()` -> `Self::from_native(&Config::default())`; remove `#[cfg(test)] native_default()`; update config/tests.rs accordingly.
2. kv-research gets `sui_profile()` (new small module, e.g. benchmarks/kv-research/src/sui_profile.rs + sibling tests) holding the former default values verbatim; applied wherever the old defaults were implicitly used (prepared remote.yaml path, resources.rs fallback, tests). Test asserts field-by-field equality with copied old values (BK11-4 messages, TST rules).
3. Fork: apply `with_native_index(&thdb_config(metric_conf))` only when the database document omits the `index` section (presence detection at parse time); stated sections still win. Report the env/debug nuance.
4. Metric label string "sui_write_gate" KEPT (external contract: lockprof-report.py, kv-research runner metric names). Rust-side renames of Sui-named items proceed; report the kept string.
5. Fork env var names SUI_TH_READ_PROFILE_LIMIT / SUI_TH_NATIVE_WRITE_PROFILE_LIMIT unchanged (fork-side glue; assignment only renames SUI_TH_KV_CAPTURE_DIR).
6. Do not touch sibling-owned files (distributed/storage.rs, wal/*, tcp/control/*, tcp/durable_progress.rs, durability/frontier.rs); list any Sui mentions left in them.

## Remaining work (in order)

1. Read remaining unknowns: paper-benchmark/src/storage/distributed.rs (full), kv-research prepared-remote.yaml writer (does it state index?), latency_fixture.rs config build, adoption_crash.rs config build, for_sui_shape/configure_sui_read_cache bodies, WriteBatch visibility, fork tidehunter_util/tests.rs sharded usage, remote_db.rs mod declarations area (3460-3490), docs hits.
2. Core rename: `git mv tidehunter/src/distributed/sui.rs tidehunter/src/distributed/db.rs`; `git mv tidehunter/src/distributed/sui tidehunter/src/distributed/db`; update distributed/mod.rs (`pub mod db;` + `pub use db::{Db, DbIterator};`); sed/rust-analyser update all `crate::distributed::sui` refs in core tests to `crate::distributed::db`; rename remote_db/sui_adapter_tests.rs -> db_adapter_tests.rs (+ mod decl), sui_timing_metrics_tests.rs -> db_timing_metrics_tests.rs (+ mod decl); neutralize doc comments ("Explicit Sui adapter" -> "native-or-remote database handle"), error strings ("Sui database still has live owners" -> "database still has live owners"), `configure_sui_read_cache`/`for_sui_shape` neutral names, `SuiDb` aliases in tests -> `Db`; rename test fns starting `sui_` if cheap (mechanical); kv_capture env var + doc neutral.
3. Core defaults: hybrid/config.rs Default + doc; remove native_default(); config/tests.rs rewrite; remote_db.rs doc ~467-472 neutral; docs/distributed/ARCHITECTURE.md + docs/research/PER-OWNER-VISIBILITY-DESIGN wording.
4. kv-research: import renames (9+ files), sui_profile() + sibling test, apply at implicit-default sites. Keep changes limited (Main constraint; KvCacheBench active in same crate).
5. paper-benchmark: import rename; explicit config if defaults implicitly used.
6. Sui fork: `git checkout -b tps/11-generic-distributed-db` (from 36b83ef1); edit tidehunter_util.rs imports + rocks/mod.rs imports + explicit index passing; produce exact diff (git diff) for parent to build on desktop.
7. Laptop-checkable now: `python3 -B .github/scripts/checks.py test-layout` (rc=0); grep sweeps for leftover `distributed::sui`, `SUI_TH_KV_CAPTURE_DIR`, `sui` in tidehunter/src.
8. Desktop (WHEN HOLD LIFTS): rsync worktree excluding target/.git to ~/th/src/generic-db; `~/th/chk.sh generic-db <tag> distributed`; separately `cargo +1.90 fmt --all -- --check` and paper-benchmark check/build; report chk tag.
9. Final report: file list, renamed public items, fork diff summary, metric decisions, kept-Sui-mention list, chk tag, needed rev bump note.

## Open questions (non-blocking; proceeding with defaults above)

- Fork passing thdb_config to coordinator makes index rows env/debug-conditional (perpetual: max_maps x2, blob cache 2*frag; debug builds: 32MiB frag). Assignment says pass from thdb_config; proceeding, will report nuance.
- Whether prepared kv-research remote.yaml states `index` (decides where sui_profile applies) — to verify in step 1.

## Desktop state owned

None. No rsync done, no chk.sh runs, no queued jobs, no scratch dirs created on desktop.
