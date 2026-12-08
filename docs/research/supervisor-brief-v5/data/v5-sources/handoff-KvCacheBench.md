# Handoff: KvCacheBench (wave3/71-kvcache-bench)

Date written: 2026-12-07 (session interrupted by parent for omp restart; desktop under HOLD).

## Goal

Add a generic LLM KV-cache workload to `benchmarks/kv-research` (benchmark crate only;
no core `tidehunter` changes; no Sui naming). Worktree:
`/home/hybr1d/Desktop/PDM/TideHunter/scratch/Wave3/kvcache-bench`, branch
`wave3/71-kvcache-bench`, base `wave3/64` @ `6dda7055`. Tree was clean; **no edits made yet**.

Spec source: `local://KVCompare-report.md` §6 (read in full; key points below).

Spec requirements:
- Value classes: A = 4096 B, B = 65536 B, optional C = 1 MiB.
- Dataset size configurable (default ~20 GB desktop; 100 GB GCP).
- Reads as batches of N scattered keys per step (N ∈ {1, 8, 64, 512}) through the
  existing multi_get/batched read API.
- Key distribution uniform and Zipf (theta configurable).
- Read/write mix 97–99% reads; writes at native tier only; bounded outstanding writes.
- Concurrency (reader callers) configurable; duration-bound cells.
- Report per-op and per-batch latency distributions (p50/p99/p999), ops/s, MB/s,
  per-block amortized latency.
- Every read validated against the written value checksum.
- Reuse existing kv-research config/runner/report structures; extend, do not add a
  second convention.
- Unit tests: key/batch generation determinism, Zipf parameter bounds, checksum
  validation failure detection.
- Deliver one perflab cell definition snippet (text only; do NOT edit perflab.py)
  for c16 batch 64, class A and class B.
- Checks: `~/th/chk.sh kvcache-bench <tag> <kv-research test filters>` rc=0, fmt,
  test-layout 0. Return: files, config fields, example job JSON, chk tag.

## Coordination constraints

- GenericDb is renaming `tidehunter::distributed::sui` -> `tidehunter::distributed::db`
  across kv-research on branch wave3/70. **Before editing, message GenericDb
  (`write agent://GenericDb`) with the kv-research files I will touch** and keep edits
  out of import lines it changes. Files currently importing `distributed::sui` (from my
  worktree, pre-rename): `src/adoption_crash.rs`, `src/backends/tidehunter.rs`,
  `src/backends/tidehunter/open_record.rs`,
  `src/backends/tidehunter/replay/latency_fixture.rs`,
  `src/backends/tidehunter/replay/tests.rs`, `src/leased_fixture.rs`,
  `src/op_replay/arm.rs`, `src/op_replay/stream.rs`. My planned files (config.rs,
  workload.rs, runner.rs, report.rs, examples/docs) do NOT import `distributed::sui`,
  so conflict risk is low, but the message is still required by the assignment.
- Parent HOLD (2026-12-07 ~00:45): desktop kernel corrupted (Bad page state, 79 NVMe-oF
  Read Internal Errors). **No desktop measurements, nvmet actions, or long builds until
  parent says desktop rebooted and dmesg clean.** Laptop-side code work continues.
  Results measured on the desktop after 00:43 are void.
- Do not commit/push.

## What the crate already provides (verified by reading code)

The kv-research crate is already a generic synthetic-workload harness; "profiles" like
`point-read`/`read-many` are a **lab-layer convention**, not a crate concept:

- `scratch/PerfLab/perflab.py`: `PROFILE_MIX` maps profile names to `OperationMix`
  weights (`point-read` = mix(read=100); `read-many` = mix(get_many=100); etc.);
  `_cell(...)` catalogue entries; `_distributed_job(...)` builds the lab job JSON.
- `experiments/kv-comparison/cloud_campaign.py::make_run_config` (line ~3074) translates
  a lab job into the crate's `RunConfig` JSON: `dataset{keys,value_size,entropy}`,
  `workload{kind:"synthetic",distribution,mix,batch_size}`,
  `execution{mode,concurrency,queue_capacity,request_timeout_ms}`,
  `phases{preload,warmup_operations,measurement_operations[,measurement_seconds]}`,
  `limits{...}`. `measurement_seconds` is already passed through (duration-bound cells
  supported; requires closed_loop, positive, < deadline, ≤ 86400).
- Crate structures (`benchmarks/kv-research/src/`):
  - `config.rs` (1006 lines): `RunConfig`, `DatasetConfig{keys,value_size,entropy}`,
    `KeyDistribution::{Uniform,Zipf{exponent}}` (exponent validated finite in (0,2]),
    `OperationMix{read,put,delete,missing_read,get_many,put_batch}`,
    `WorkloadConfig{kind:SyntheticKind::Synthetic,distribution,mix,batch_size(2..=1024),
    put_key_policy,oracle_presence,capacity_step}`, `ExecutionConfig`, `PhaseConfig`
    (incl. `measurement_seconds`), `LimitsConfig`. `validate()` holds all admission
    bounds. `dataset.value_size` whitelist is currently
    **64 | 256 | 512 | 1024 | 4096 | 8192 | 16_384 | 65_536** (class A and B admitted;
    **1 MiB class C NOT admitted**). `limits.max_bytes` default 64 GiB, `max_keys`
    default 10M (100 GB / 4 KiB = 26.2M keys needs a limits override; 20 GB fits).
  - `workload.rs`: `WorkloadGenerator` (deterministic StdRng per seed; `next_item()`
    picks operation by mix weights; GetMany/PutBatch draw `batch_size` keys;
    `next_key()` honors Uniform/Zipf), `zipf_rejection_inversion` (O(1), ranks 1..=n),
    `ValueDigests` (packed `(len<<32)|crc32` fingerprint per key; `record`/`matches`),
    `key_bytes`/`value_bytes` (Blake2b-seeded deterministic values).
  - `runner.rs`: `KeyOracle` wraps `ValueDigests` + per-key delete/put state; reads are
    validated (present values compared; absence rules by `oracle_presence`);
    `run_phase(..., measurement_seconds, ...)` implements duration-bound measurement;
    manifest records `measurement_end`, `measurement_exposure_ns`,
    `measurement_ended_by_duration`.
  - `report.rs`: `LatencyAccumulator` (base-2 ns histogram) -> `DistributionSummary`
    with `p50/p90/p99/p999_upper_bound_ns`, mean/min/max/count; `samples.csv` carries
    per-sample `api_ns`, `logical_keys`, `bytes`; `manifest.json` carries counters
    (offered/completed/succeeded/logical_keys). **No explicit ops/s, MB/s, or
    per-block amortized latency fields found in summary/manifest yet** — must check
    `experiments/kv-comparison/analyze.py` (and/or report) for where rates are derived
    before deciding whether the crate must add them or the analysis layer already does.
- Existing runner limitation text already states batch latency is one API call and
  per-key latency is not inferred; logical key counts are reported separately.

## Design decision taken (extend, not second convention)

Express the KV-cache workload through the existing `RunConfig` fields
(mix + distribution + batch_size + value_size + keys + measurement_seconds +
concurrency), delivered as: an example config / documented recipe + unit tests +
perflab cell snippet text. Likely small crate gaps to fill (verify each before
implementing):
1. Class C 1 MiB: extend `dataset.value_size` whitelist (optional per spec). Note:
   for `backend.kind == "tidehunter"`, `validate()` computes
   `encoded_batch_bytes = (value_size + KEY_BYTES + 32) * batch_operations + 96` with
   `batch_operations = 2` when `put_batch == 0`, and compares against owner
   `batch_limits.max_encoded_bytes` (default 320 KiB) — a 1 MiB cell would need raised
   `batch_limits` in the job config; document this.
2. ops/s, MB/s, per-block amortized latency in the report — only if analysis layer does
   not already derive them (check `experiments/kv-comparison/analyze.py`).
3. N=1 batches = point reads (mix.read); N ∈ {8,64,512} = get_many + batch_size (all
   within 2..=1024). No new batch machinery needed.
4. Writes native-tier only + bounded outstanding: `backend.options.durability_tier
   ="native"`, `execution.queue_capacity` bounds in-flight; no new mechanism expected.

## Unit tests already present (reuse/extend, do not duplicate)

`src/workload/tests.rs`: `mix_is_reproducible_and_batches_keep_ordered_key_vector`
(determinism), `zipf_sampler_is_bounded_and_skewed` (Zipf bounds),
`value_fingerprints_detect_bytes_length_and_another_keys_value` (checksum failure
detection), plus sweep/put-policy tests. `src/config/tests.rs` covers validate bounds.
New tests should target the KV-cache recipe specifics (e.g., class sizes admitted,
batch-64 generation determinism under the KV-cache mix, checksum mismatch detection at
4 KiB/64 KiB).

## Test-layout rule (TST-3, docs/RUST_GUIDELINES.md)

No inline `mod tests { ... }` bodies or `#[test]` in production files; production file
ends with `#[cfg(test)] mod tests;` and tests live in `foo/tests.rs` (or `foo_tests.rs`
with `#[path]`). `test-layout` check: `.github/scripts/checks.py` profile `test-layout`
(ratchet baseline `.github/scripts/test-layout-baseline.txt`, may only shrink).

## Checks (blocked by desktop HOLD)

- `~/th/chk.sh <name> <tag> <filters>` on desktop 192.168.1.3 (ssh
  `-i /home/hybr1d/cachy_os -o ControlPath=none hybr1d@192.168.1.3`): runs clippy for
  tidehunter (3 configs) and `clippy -p kv-research --all-targets --features test-utils
  -- -D warnings`, then `cargo test -p tidehunter` per filter. For kv-research test
  filters, follow the `~/th/chk59.sh` pattern: run chk.sh, then append
  `cargo +1.90 test --locked -p kv-research --features test-utils -- <filters>` inside
  the same slot/flock/log. Worktree must be rsynced to `~/th/src/kvcache-bench`
  (exclude target, .git) first.
- fmt: `cargo fmt` check; test-layout: `python3 .github/scripts/checks.py test-layout`
  (verify exact invocation in checks.py).
- Nothing has been run yet; no chk tag exists yet.

## Desktop state I own

None. No scripts, run dirs, queued jobs, or measurements created by me. No nvmet
actions. (Parent owns the transport matrix and the HOLD.)

## What remains, in order

1. Message GenericDb with the files I will touch (required before editing).
2. Read `experiments/kv-comparison/analyze.py` (and `report.rs` remainder) to decide
   whether ops/s, MB/s, per-block amortized latency need crate-side additions.
3. Decide final design (recipe vs. minimal crate extensions); if a public API/config
   shape decision is needed that exceeds the assignment, escalate to Main.
4. Implement: config whitelist extension (class C, optional), any report additions,
   example config JSON, docs note, unit tests in existing tests.rs files.
5. Write perflab cell snippet text (c16, batch 64, class A 4096 B and class B 65536 B)
   using the `_cell(...)`/`PROFILE_MIX` conventions; do not edit perflab.py.
6. Laptop-side: `cargo fmt` on the worktree if feasible without desktop; test-layout
   check locally (python, no build).
7. After parent lifts HOLD: rsync to desktop, run chk.sh with a fresh tag + kv-research
   test filters, fmt, test-layout; collect rc=0 evidence.
8. Final report: files, config fields, example job JSON, chk tag.

## Open questions

- Does the analysis layer already compute ops/s, MB/s, per-block amortized latency from
  samples.csv/manifest? (determines whether report.rs must change)
- Is class C 1 MiB in scope for this ticket or optional-deferred? (spec says optional;
  whitelist extension is small but touches shared validation + docs)
- Whether "bounded outstanding writes" needs anything beyond `queue_capacity` (mix-mode
  closed loop bounds all in-flight requests; interference mode has put_concurrency but
  is a different convention).
