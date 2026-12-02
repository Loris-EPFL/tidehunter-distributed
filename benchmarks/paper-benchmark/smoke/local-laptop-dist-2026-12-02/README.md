# E3 — paper driver, five local owners (2026-12-02)

**LOCAL.** One laptop kernel, five file-backed kernel NVMe/TCP targets on
loopback (`198.18.0.11-15`), one coordinator. Not paper-comparable: the dataset
is 3.96 M keys, not 1 TiB, and every byte shares one host. This run answers the
Campaign 2 blocker "does the vendored paper driver drive the distributed path
end to end, and do the paper's own report lines come back", not "what is the
paper's distributed throughput".

## Tree, build and case

| item | value |
|---|---|
| integration tree | `perf/wave3` + staged paper driver, snapshot commit `ca09da27` (pre-rebase; later peers' `recovery`/sync-core commits are not in this run) |
| build | `cargo 1.90.0`, profile `bench-release` (fat LTO, `panic=abort`), `target-cpu=x86-64-v3`, built inside `tidehunter-gcp-build` (glibc 2.34); binary max GLIBC symbol 2.34 |
| `paper-benchmark` sha256 | `f5306751563f8709dfd46d877750888cd2191269736e21d6d8f808aac5e8fc58` |
| `kv-research` sha256 | `8b4b9dd3d46a80d88b4e514fc98a3a48dd6a557ff4d241a44e213eaec013addc` |
| case | 5 owners, `nvmeof_route: live`, TCP, durability tier **native**, `durable_cut` absent (engine default) |
| owner geometry | `fragment_bytes` `1073737728` (1 GiB − 4 KiB; leased live extents must be < 1 GiB), `wal_file_bytes` `2147475456` (2 fragments) — recorded in `dist/remote.json` and `dist/prepared-options.json` |
| coordinator index | paper `db_parameters`: `frag_size` 1 GiB, `wal_file_size` 10 GiB, 131072 cells, 1 cell per mutex |
| dataset | 3.96 M keys × (32 B key + 1 KiB value) = 4.18 GB app bytes; 36 write / 36 mixed threads; Uniform, Zipf 0; fill then 30 s mixed at 50 % reads, 5 s pause |

Why 3.96 M keys and not 8–16 GiB: `prepare-external-case` caps
`max_batches_per_partition` at 1,000,000. With five owners the prepared budget
is `keys/5 + 4096`, so ~5 M keys is the largest paper-shaped fill. Native and
distributed use the same config; only `--backend` differs.

Commands (see the run harness, kept outside the tree at
`scratch/Wave3/paper-e3-run.py`): `paper-benchmark --backend thdb|dist
--parameters-path <config> --db-path <db>` for fill; `--reuse <db> --read-mode
get|exists|lt` for each measured phase.

## Driver report lines (its own output, unedited)

| run | phase | rate | p50 | p90 | p99 | p99.9 | p99.99 | p99.999 |
|---|---|---|---|---|---|---|---|---|
| native | fill | 853 K writes/s, 833 Mb/s | 7 | 101 | 245 | 911 | 1330 | 4397 |
| native | mixed Get, fresh | 418 K ops/s, 408 Mb/s | 2 | 44 | 153 | 478 | 195872 | 394240 |
| native | mixed Get, reopen | 410 K ops/s, 400 Mb/s | 3 | 47 | 425 | 6331 | 166432 | 451136 |
| native | mixed Exists, reopen | 742 K ops/s, 725 Mb/s | 2 | 62 | 193 | 603 | 101200 | 185216 |
| native | mixed Lt(1), reopen | 410 K ops/s, 400 Mb/s | 4 | 88 | 1262 | 9880 | 19580 | 41496 |
| dist | fill (two cells) | 45 K writes/s, 44 Mb/s | 786-796 | 1113-1119 | 1754-1778 | 8838-10942 | 44560-55416 | 119600-601472 |
| dist | mixed Get, fresh (two cells) | 55 / 59 K ops/s, 54-57 Mb/s | 523 / 559 | 1238 / 1268 | 2298 / 1974 | 14044 / 3522 | 70912 / 11920 | 154112 / 18712 |
| dist | mixed Get, reopen | 17 K ops/s, 16 Mb/s | 614 | 1851 | 9888 | 196896 | 3171840 | 3344384 |
| dist | mixed Exists, reopen | 87 K ops/s, 85 Mb/s | 69 | 1046 | 1709 | 2586 | 13828 | 256032 |
| dist | mixed Lt(1) | **open failed** | — | — | — | — | — | — |

Latencies are the driver's `Latency(mcs)` line. `fill`/`mixed` lines are in
`native/*.log` and `dist/dist-*.log`; the raw percentiles are there.

## Mean in-flight (Little's law, Prometheus histograms)

`mean_inflight = Σlatency_µs / 1e6 / Δt` over each phase's active scrapes
(2 s sampler on the driver's own `:9092/metrics`; read and write families are
separate). This is the number the `mean in-flight` column of the Campaign 2
matrix should carry.

| run | phase | reads: rate / mean latency / in-flight | writes: rate / mean latency / in-flight | total |
|---|---|---|---|---|
| native | fill | — | 848 K/s / 39.1 µs / 33.2 | 33.2 |
| native | mixed Get, fresh | 195.2 K/s / 1.94 µs / 0.38 (28.4 s window; mean < p50, see note) | 205.1 K/s / 164.1 µs / 33.7 (30.4 s window) | not summed |
| native | mixed Get, reopen | 195 K/s / 54.9 µs / 10.7 | 195 K/s / 124.2 µs / 24.2 | 34.9 |
| native | mixed Exists, reopen | 359 K/s / 1.26 µs / 0.45 | 359 K/s / 93.5 µs / 33.6 | 34.0 |
| native | mixed Lt(1), reopen | 202 K/s / 117.7 µs / 23.8 | 202 K/s / 56.2 µs / 11.4 | 35.2 |
| dist | fill | — | 44.9 K/s / 790 µs / 35.5 | 35.5 |
| dist | mixed Get, fresh | 25.8 K/s / 360 µs / 9.3 | 26.0 K/s / 931 µs / 24.2 | 33.5 |
| dist | mixed Get, reopen | 7.2 K/s / 2619 µs / 18.9 | 7.2 K/s / 2054 µs / 14.8 | 33.7 |
| dist | mixed Exists, reopen | 42.5 K/s / 1.20 µs / 0.05 | 42.5 K/s / 806 µs / 34.2 | 34.2 |

Every measured phase holds 33–36 writes in flight, i.e. all 36 client threads
are occupied; the distributed slowdown is latency per call, not lost
concurrency. Exists is an index-only check and never overlaps. Note: in the
native fresh Get cell the read histogram's `_sum/_count` mean (1.94 µs) is
below its own p50 (2 µs) and is reported as scraped, not used for a concurrency
claim; its read and write activity groups also span slightly different
windows, so no total is summed there.

## Host saturation (2 s sampler: /proc/stat, meminfo, vmstat, pressure/PSI)

| run | phase | min MemAvailable | swap in/out (pages) | max CPU busy | max PSI cpu / mem / io |
|---|---|---|---|---|---|
| native | fill | 20.9 GiB | +370 / +12 512 | 46.7 % | 1.8 / 0.6 / 87.2 % |
| native | mixed Get, reopen | 20.9 GiB | +276 073 / +983 084 | 49.9 % | 3.9 / 35.9 / 73.2 % |
| native | mixed Exists, reopen | 19.0 GiB | +332 655 / +507 696 | 58.8 % | 3.0 / 25.5 / 87.2 % |
| native | mixed Lt(1), reopen | 18.6 GiB | +465 464 / +1 800 425 | 58.6 % | 7.4 / 32.6 / 78.8 % |
| dist | fill | 20.3 GiB | +46 149 / +54 020 | 55.6 % | 33.0 / 2.2 / 25.9 % |
| dist | mixed Get, reopen | 19.5 GiB | +21 395 / +9 549 | 86.8 % | 37.7 / 1.8 / 33.0 % |
| dist | mixed Exists, reopen | 19.6 GiB | +28 668 / +26 151 | 59.7 % | 20.3 / 6.7 / 34.1 % |

The native reopen cells swapped (the mixed phase writes ~11 GB per 30 s at
700 K ops/s, so the page cache exceeds 31 GB). The distributed path's
page-ins/outs were small but nonzero (table above); no per-cgroup attribution
was measured, so they are not assigned to the run. It is CPU/PSI-cpu bound:
dist fill consumes ~33 % PSI-cpu at only 45 K writes/s, the copied/loopback
parse cost, not disk.

## Verdict

**The dist path works end to end with the paper driver.** A fresh prepared case
opens, fills, runs a measured mixed Get phase, and reopens for a measured
Exists phase; every line is the paper's own format and the acknowledgement
contract line reads `native (owner page cache)`. Owner receipts are
`"tier": "native"` for all five owners, and the prepared geometry is 1 GiB −
4 KiB fragments as the paper case requires (1 GiB exactly is refused for leased
live extents; the page-3 Sui rule).

Local cost, relative only: dist fill is **19×** slower than native (45 K vs
853 K writes/s) and the reopen Get mixed phase is **24×** slower (17 K vs
410 K ops/s). The fresh mixed phase is 55–59 K vs 418 K (7–8×). In-flight is
identical (~34), so the gap is per-operation latency: a loopback NVMe/TCP
round trip and coordinator parse, not a client-side stall.

## Open items for Campaign 2

1. **Exact 1 GiB owner fragments are not expressible** through the reviewed
   prepare path. This run added a `paper` geometry (`1 GiB − 4 KiB`, ten
   fragments) to `OwnerWalGeometry`, `cloud_campaign`'s geometry set and
   `cloud_controller.prepare_tide`'s map. That change is needed for the cloud
   paper case and should be reviewed/digested with the rest of the prepare
   profile.
2. **The prepared-case document does not carry the top-level `transport`**
   that `kv_research`'s options reader requires; the paper driver must add
   `{"kind":"tcp"}` from the prepared owner control route. Either
   `prepare_tide` should emit it (as `cloud_campaign.make_run_config` does), or
   every consumer must. This run patched the document in the harness.
3. **Reopen is the dominant local cost**: a `--reuse` open replayed ~3.9 GB of
   owner history in ~380-400 s before the measured phase. Campaign 2 must
   budget it per cell (a cell that fills and measures once does not pay it;
   a reuse cell does). It is also why the reopen Get cell fell to 17 K ops/s.
4. **Two intermittent open failures**: `remote operation deadline expired`
   (34.5 s owner lifecycle timeout) on a fresh fill after a previous run's
   teardown, and again on the Lt reopen immediately after the Exists phase.
   In both cases the owners were up and the failure was an owner-connection
   deadline, not a refused configuration. It reproduced on 2 of 8 opens and
   needs a diagnosis before a 1 TiB cell is attempted; the fresh fills and the
   Get/Exists reopens succeeded.
5. The coordinator pre-faults ~3.0 GB of index WAL at open even with zero
   data (`Storage used 3.0 Gb` in every dist cell before writes). It is
   resident memory to charge in the paper memory row, and it must be deleted
   per cell locally.
6. Lt on the distributed backend is **not yet validated**: its open failed, so
   the hybrid iterator over the coordinator index has no measured dist cell in
   this run. Native Lt works (410 K ops/s, p99 1.26 ms).

## Files

`config.yml` — the exact driver config. `native/` — fill, Get, Exists, Lt logs,
per-phase host samples, final Prometheus scrapes, analysis JSON. `dist/` —
fill, Get and Exists logs, the Lt open failure, prepared options/remote config,
prepare input, five owner durability receipts, owner start proofs, host
samples, final scrapes, analysis JSON. Data was deleted after each cell; no
database or WAL is included.
