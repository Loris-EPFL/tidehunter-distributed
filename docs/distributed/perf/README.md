# Distributed Tidehunter performance defects

Base commit: `5f3cf3d9` (branch `w4/e2a-measurement`).

Evidence for all numbers: extracted copy `/tmp/ra1/paper_result.json`,
`/tmp/ra1/read-evidence/read-evidence.json` and `/tmp/ra1/paper-config.json`
for case `DRAD-paper-device-ra-dist-1024-pack-r0-bd8512e9b9f89cdf8991`.
Values marked [INFERENCE] are derived, not directly measured.

Issues:

| Document | Issue | Owner | Branch | Status |
| --- | --- | --- | --- | --- |
| [batched-read-lane-path.md](batched-read-lane-path.md) | Batched reads always use the lane worker path | ReadPath | `perf/read-path` | PR [#375](https://github.com/Loris-EPFL/tidehunter-distributed/pull/375) |
| [read-grant-thrash.md](read-grant-thrash.md) | 8 file grants against 16 namespaces cause miss and eviction churn | ReadPath | `perf/read-path` | PR [#375](https://github.com/Loris-EPFL/tidehunter-distributed/pull/375) |
| [per-group-submission.md](per-group-submission.md) | One `io_uring_enter` per file group and linear grant lookup | ReadPath | `perf/read-path` | PR [#375](https://github.com/Loris-EPFL/tidehunter-distributed/pull/375) |
| [fixed-timer-waits.md](fixed-timer-waits.md) | Fixed sleeps in W4, R5 and R3 | WriteStall (W4), ReadPath (R5, R3) | `perf/write-stall`, `perf/read-path` | W4 PR [#371](https://github.com/Loris-EPFL/tidehunter-distributed/pull/371); R5/R3 PR [#375](https://github.com/Loris-EPFL/tidehunter-distributed/pull/375) |
| [packed-page-waits.md](packed-page-waits.md) | Packed-page deferral (W2) and overlap waits (W3); measure first | WriteStall | `perf/write-stall` | PR [#371](https://github.com/Loris-EPFL/tidehunter-distributed/pull/371) |
| [write-window-occupancy.md](write-window-occupancy.md) | Window occupancy is caller-bound, not a defect | none | none | Not a defect |
| [read-row-order-confound.md](read-row-order-confound.md) | Plain reads run before the write rows, batched reads after | RaCells | `perf/harness-ext` | PR [#372](https://github.com/Loris-EPFL/tidehunter-distributed/pull/372) |

The design is frozen except for bugs and optimizations. Each document states the
approved decision, the verification rows, and the counters.

Documentation PR:
[#370](https://github.com/Loris-EPFL/tidehunter-distributed/pull/370).
