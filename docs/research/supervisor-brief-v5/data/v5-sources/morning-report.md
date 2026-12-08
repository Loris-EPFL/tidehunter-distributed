# Overnight report, 2026-12-07 (LOCAL-DESKTOP)

## Fixed overnight
| Item | Result | PR |
|---|---|---|
| NVMe-oF read EIO (killed Sui and read runs) | Kernel nvmet bug: buffered `IOCB_NOWAIT` read of a partly cached range returns a short count -> Internal Error + DNR -> EIO (user-space repro: `preadv2(8192, RWF_NOWAIT)` -> 4096). Upstream master still has it. Engine fix: after an EIO, re-read the range one 4 KiB page per command (cannot be partial). Sui A/B: 8/8 runs pass, up to 49 retries/run, 0 exhausted. | #255 |
| Synchronous tier regression (d127765a) | owner WAL maps prefaulted on the mapper thread, not at open: c16 sync p50 2.49 -> 1.69 ms, +40% calls/s | #256 |
| Owner stall (status/adopt queued 2-79 s) | nudge barrier on the syncer, slot released; pin release takes no owner-wide flush. Stall capture: FI12 8/8 PASS, FIXED8 3/4 (1 FAIL) | #259 |
| Transport | poll queue + polled writes (native only): c1 read 19.5 -> 16.4 us (floor 15.4), c16 read 113K -> 162K/s, p99 740 -> 243 us, c1 write 39.7 -> 35.2 us, c16 write 145 -> 136 us | lab baseline `TH_LAB_POLL=1` |
| Generic core | `distributed::Db`, neutral defaults, Sui profile in benchmarks | #258 |
| KV-cache benchmark | recipe + per-key amortized latency | #257 |

## Open
- 64 KiB mixed c16: 3 bursts of 10 s write-outcome timeouts; owner `prelease_live_extent` 2-12 s [INFERENCE: prewrite zeroing competes with ~490 MB/s on the desktop disk].
- Lab disk: root reached 94% -> `jbd2/loop0` blocked 122 s at 07:18 (voids run5 and pollutes stall-capture throughput). fstrim of the lab image freed 190 GB (318 GB free). Kernel W taint at 02:25 (kswapd allocation warning under memory pressure).
- 1-caller write: 39 us = wire 16.3 + software ~23 (hand-off 2.9, submit 3.4, publication 3.6 + 3.1, front 3.1). Worker pre-park spin under test.
- Change 1 (10 us owner-worker pre-park spin) REJECTED: c1-64 ABBA x2, n=4/arm, no overlap: p50 38.44 -> 40.19 us, p99 60.9 -> 64.1 us, calls/s -5.7%, coordinator CPU +26%. Spin catches 12.7% of commands at ~50 us inter-arrival. Branch wave3/74 not opened as a PR.
- Bisect: #256 prefault causes the native c16 regression (noprefault 72.6K/72.0K calls/s, p99 362/364 us; fi12 failed 2/2). PrefaultFix agent fixing.
- Concurrency ladder (fi8, polled, 2 repeats): writes 64 B c1 20.9K/38.4/60.9, c2 33.5K/40.1/81, c4 51.8K/50/197-222, c8 76.7K/75.3/206-213, c16 70-77K/136.5/319-376 (calls/s / p50 / p99 us). Reads 1 KiB c1 39.3K/16.4/24.8, c2 72.4K/18.0/36, c4 117K/22.5/61, c8 150K/33.1/122, c16 170K/52.7/275. Knee c4-c8. Read cells c8 (ld-1) and c16 (ld-2) failed post-workload qualification on fi8 (no #255 read retry).
- Owner memory A/B (noprefault arm, ABBA x2): 4 GiB owners make native writes much worse (c8 calls/s 1.4-67K vs 74-77K, p99 0.56-14 ms vs 213 us; c16 p99 2.8-4.9 ms vs 332-355 us); reads unchanged. Keep 900 MiB on the desktop. [INFERENCE] larger cgroup dirty-page budget -> bursty writeback on the loop-backed disk. GCP risk: large owner RAM -> watch dirty writeback (vm.dirty_* is allowed there).
- Host note (user, 2026-12-07): the desktop OS will change before the GCP run. Desktop numbers are host-specific (CachyOS vm.dirty_bytes=256 MiB, loop dio=0 on btrfs QLC). Every campaign records OS, kernel, vm.dirty_*, storage stack; arms compare only within one host config.
- Prefault fix A/B (fi13 + deferred tier-gated prefault vs fi13): native c16-64 74.3K/76.2K vs 74.4K/75.2K calls/s, p99 338-371 vs 331-345 us (no regression); synchronous p50 1.691/1.705 ms vs 2.472/2.463 ms, ~5.5K vs ~4.0K calls/s. PR #256 update pending its chk.
- Lock removal A/B (parallel publication 931c6c5d vs budget0 vs stock, 10 invocations, 7 cells, clean): par/budget0 throughput c1 0.987 (within noise), c2 1.027, c4 1.069, c8 1.093, c16 1.167; c16 p50 -23%; par/stock c16 1.297. c1 coordinator CPU +47% (74.6-75.1 vs 50.5-51.5 us/call). Decision: fix c1 overhead (coalesced tracker wakes), confirm with c1/c4/c16 + mixed A/B. c16-65536 write cell dropped: fails on stock too (100 x 10 s outcome deadline misses), separate issue.
- Lock removal confirmed (e207fc59: tracker wakes batched at capacity/4; PR #262): par/budget0 c1 thr 0.996, p50 0.952, p99 0.961, CPU 0.952 (was +47%); c4 thr 1.065; c16 thr 1.218, p50 0.744. Ack independent of the tracker (pinned-tracker test). Decision: remove the publication lock from the ack path; fi14 carries it (5f1192d5 + 0f1fe79d), config parallel_publication default off, gate runs it on.
