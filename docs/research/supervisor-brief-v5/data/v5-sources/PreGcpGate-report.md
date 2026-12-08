# Pre-GCP gate report — fi14 (wave3/fixes-integration14 @ 0f1fe79d)

Date: 2026-12-08. Worker: PreGcpGate. Desktop: cachyos-hybr1d (192.168.1.3).
Status: RUNNING — results sections fill in as stages complete.

Known-bug notice (Main, 2026-12-08 ~14:3x, during the gate run): the test
suites with parallel_publication on found a liveness bug in the batched
tracker wake (0f1fe79d): a cold consumer (published-floor wait, wait_settled,
durable-cut wait) can stall when no backlog builds, e.g. at the end of a
cell, drain or checkpoint. Signatures: "published prefix wait deadline
expired", "durable cut did not cover sequence", "write outcome not
resolved". The fi14 arm runs with the flag on; a cell that ends in such a
wait may time out. Directive: keep running; record fi14 failures with these
signatures as this known bug, retry at most once, continue with the
remaining steps. A fix is in progress; gate A needs a rerun on the fixed
binary.

## Trees and arms

- Candidate: scratch/Wave3/fi14, branch wave3/fixes-integration14 @ 0f1fe79d
  (fi13 + write grouping ccc9b290 (defaults off) + deferred prefault fix 24ee66ba
  + comment fix 265a504d + parallel publication 5f1192d5, 0f1fe79d).
  Desktop copy ~/th/src/fi14 verified byte-identical (empty rsync dry-run).
- Control: scratch/Wave3/arm-fi13 (fi13 unmodified, HEAD 0ca3a5d8).
- arm-fi14: scratch/Wave3/arm-fi14, label fi14-0f1fe79d, BUILD.DONE
  2026-12-08T12:16:38+01:00, kv-research sha256
  b1e643a69bdd49baa426916681fe3aaab7e986b81a53777ec738c3b4da864abf.
- arm-fi13: kv-research sha256
  7f1baf75c25d82e77c861f15f99f03a2935becd17483671a2205c7e4494c6a10.
- KVBaseline notified of the arm path and shas at 12:2x; it confirmed wiring
  (sha-gated campaign runner) and needs no action.

## Environment (Gate A / scaling / stall / kvcache invocations)

Common: TH_LAB_POLL=1 (stall capture excepted), TH_PROBE_WAL_PREWRITE=1,
TH_LAB_COORDINATOR_CPUSET=0-4,16-20, TH_LAB_OWNER_CPUSET=8-12,24-28,
TH_LAB_COORDINATOR_MEMORY_MIB=16384, TH_LAB_CONC_LADDER=1, TH_LAB_CELL_20S=1,
TH_LAB_CALLER_DISPATCH=0, TH_LAB_SETTLE=1, TH_LOCK_WAIT_SECONDS=14400,
TH_LAB_READTAIL=1 (defines the mixed c16 1024 cell), owners 5, repeats 1,
--no-native --no-profile, matrix abba-ext, work /var/lib/th-reh/ext4/lab-pregcp.
fi14 arm adds: TH_LAB_PARALLEL_PUBLICATION=true TH_LAB_SEAL_MODE=work_conserving
TH_LAB_PUB_DEFER_FINALIZE=true TH_LAB_PUB_COMBINE_BUDGET_US=0.
Every invocation: with_slots_4h.sh, bounded 2 attempts, dmesg check before and
after; chain stops on a kernel fault.

## Host setup (recorded at chain start, 12:30:50)

- Linux cachyos-hybr1d 6.18.38-2-cachyos-lts x86_64, CachyOS.
- vm.dirty_ratio = 0, vm.dirty_background_ratio = 0,
  vm.dirty_bytes = 268435456, vm.dirty_background_bytes = 67108864.
- loop0 direct I/O at idle: 0 (with_slots manages per-run DIO).
- /dev/loop0 on /var/lib/th-reh/ext4 type ext4 (rw,relatime); 282G free at start.
- loadavg at start: 4.51 5.03 5.15.

## Gate A (fi13 vs fi14, ABBA x2, 11 cells)

Cells: abba-write-c1-64-native, abba-write-c4-64-native, abba-write-c8-64-native,
abba-write-c16-64-native, abba-write-c16-64-synchronous, abba-read-c1-1024,
ladder-read-c4-1024, ladder-read-c8-1024, abba-read-c16-1024,
abba-read-c16-65536, abba-point-mixed-c16-1024.
Order: fi13-a1, fi14-a1, fi14-b1, fi13-b1, then fi13-a2, fi14-a2, fi14-b2,
fi13-b2 (ABBA x2, 4 invocations per arm).
Pass rule per cell: rc=0, no failed cells,
read_eio_exhausted=0, kernel log clean; fi14 not slower than fi13 beyond noise
(>5% throughput or >10% p99) except where an expected change explains it.

Arm wiring verified live at 13:2x: the fi14 invocation coordinator config.json
carries leased_seal_mode=work_conserving, parallel_publication=true,
publication_combine_budget_us=0, publication_defer_finalize=true; fi13
invocations carry none of these keys (stock defaults).

Invocation status: fi13-a1 rc=0 13:13:11 (11/11 cells, bad=0,
read_eio_exhausted_sum=0, kerr=0). fi14-a1 rc=0 13:36:57 (11/11, bad=0,
eio=0, kerr=0). Early a1-pair signal (calls/s, fi14 vs fi13): write c1
21562/19517 (+10.5%), c4 51658/46476 (+11.2%), c8 90112/69499 (+29.7%),
c16 99980/71788 (+39.3%), synchronous 6251/3430 (+82.2%, p99 2090/5968 us,
p999 4196/135408 us); reads near parity (read-c1 +1.2%, ladder-c4 +0.7%,
ladder-c8 -0.3%, read-c16-1024 -2.0%, mixed -0.6%) except read-c16-65536
75943/80670 (-5.9%, p99 533/479 us, p999 1499/777 us) — single pair, verdict
waits for the 4-run ABBA means. Remaining invocations PENDING.

## Owner scaling (fi14, owners 2 vs 5)

Cells abba-write-c16-64-native, abba-read-c16-1024; 2 runs each owner count.
PENDING.

## Stall capture (fi14, interrupt transport)

4 runs of abba-write-c16-64-native without TH_LAB_POLL; zero failed cells and
no control queue_wait > 10 s in owner logs. PENDING.

## KV-cache (PR #257 recipe, fi14)

Cells kvcache-a-b64-c16 / kvcache-b-b64-c16 added to the desktop perflab.py
additively behind TH_LAB_KVCACHE=1 (exact _cell definitions from
benchmarks/kv-research/KVCACHE.md; KVCACHE.md itself lives on branch
wave3/71-kvcache-bench @ ddfa4dd3, not in the fi14 tree). Note: the gate
common env TH_LAB_CELL_20S=1 lifts each cell's measurements to the lab
standard window (1.4M calls, warmup 0) instead of the recipe's count-bound
131072/8192; workload shape (mix 97/3, batch 64, value classes, keys) is
unchanged. PENDING.

## Sui replay A/B (fi13 vs fi14)

Rig: the ab2/ab5 replay chain (harness /var/lib/th-reh/ext4/sui/ab-experiments/
sui-checkpoint, fixture replay-producer-20261203T030541, fleet lock, dmesg
gate, read_eio counters, prune). Engine repos created on the desktop from
thin bundles against the fi5 base: ~/th/src/fi13s @ 0ca3a5d8 (dirty=0),
~/th/src/fi14s @ 0f1fe79d (dirty=0). Builds: build.py prepare+build inside
tidehunter-gcp-build (recipe of ab5 build-fi5r.sh), sequential in one slot1
hold, then root fold of the patched harness + ab5_validate BINDING_OK + sha256.
Runs: 4, ABBA (FI13, FI14, FI14, FI13), placement A (store/perpetual=4,
checkpoints=1), driver concurrency 8, native-first, caches 0, fragment 512 MiB,
WAL file 10240 MiB, durability native, ports 27200+. Stop conditions: kernel
fault (126), read_eio_exhausted>0 (127), rc!=0.
Build results: fi13s FOLD_OK BINDING_OK (sui-node-remote sha256
0c475cf1fb2378c63cbd0fa8acce0df3d3d17dbb81c2c8bf5763b326b940a915); fi14s
FOLD_OK BINDING_OK (sui-node-remote sha256
feda77b7e94b8a53f500ba7ca5a20245e3e930d8d904ab450f0fe00ae9dd2fd6). Build
chain PREGCP-SUI-BUILDS-DONE 2026-12-08T12:48:01+01:00. Run results PENDING.

## Overall verdict

PENDING.
