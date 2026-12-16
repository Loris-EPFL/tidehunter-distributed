# Superseded in part

The supervisor brief `docs/research/supervisor-brief-2026-12-13/main.pdf` replaces
this brief's distributed-against-native decision for the fair-comparison
question. The fair campaign ran 191 cells on 13 December 2026 (USD 154.06) with
the same host type, acknowledgement contract and per-cgroup memory cap on both
arms.

| Section or result in the 10 November brief | Status in the 13 December brief |
|---|---|
| Run-7 and run-8 stage decompositions, owner timings, sync steps and device floors | Retained here. They remain the detailed one-call evidence on their fleets. The new brief cites them where it needs a stage split and does not regenerate them. |
| Run-9 and run-10 compact-fleet controls (append floors, warm/cold transport, polling) | Retained here. Not carried into the new brief, which addresses the fair comparison rather than transport A/B. |
| Cross-store scoreboard, two 1 KiB tables, other-stores figure/table, RDMA/TCP coherence and hit-ratio table | Retained here with their original inputs. Not carried into the new brief; their fleets, contracts and dates are not the fair campaign. |
| "Next work: ranked decisions", ranks 0-7 | Replaced by the fair campaign's measured gap decomposition and its ranked closable list. |
| Remote-NVMe and network-latency interpretation | Replaced where it conflicts with the fair campaign: the measured NVMe-oF completion wait is 26.55 µs per 4 KiB read at five owners, and the verbs read floor is 7.27 µs. |
| Any reading that distributed matches or beats native in some cells | Superseded for one-caller service cost. It remains true only for the campaign B configuration (about six times the aggregate RAM, a 1 GiB coordinator cache, the P arm and 8-36 callers), which the new brief reports as the unrestricted case and labels as not fair. |
| Hardware-parity-first ranking and the 64 KiB sync gap | Retained as an open observation here. The new brief does not close it; it measures a different fleet and contract. |

The new brief's `evidence/RESULTS.md`, `inputs.json` and `verify_brief.py`
record the source hashes, extracted rows and checks. No value in this directory
changes.
