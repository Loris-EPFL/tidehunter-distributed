# Distributed TideHunter paper

Single-column USENIX-style research paper on Distributed TideHunter. The
manuscript follows the structure of the original Tidehunter paper
(`arXiv:2602.01873v2`): abstract, introduction, background and design
principles, architecture, correctness under failures, performance mechanisms,
implementation, evaluation, related work, limitations, and conclusion. The text
contains no measured benchmark values; quantitative results appear in plots
explained in prose, and claims without data carry visible red `\todo{}` notes.

## Template and build

- Style file: `usenix-2020-09.sty` (unmodified USENIX style file).
- Source page: <https://www.usenix.org/conferences/author-resources/paper-templates>.
- Direct file:
  <https://www.usenix.org/sites/default/files/usenix-2020-09.sty>.
- SHA-256: `2278c83173e084a00fcf76d3227acb971f5137ecea993a5b4e13a9b2bd67b45e`.
- Document class: `\documentclass[letterpaper,twocolumn,10pt]{article}` with the
  USENIX style, switched to single-column mode with `\onecolumn` after
  `\begin{document}`.
- Build from this directory:
  `latexmk -pdf -interaction=nonstopmode -halt-on-error main.tex`.
- Current clean build: `main.pdf`, 19 pages, US letter (`612 x 792` pt), 0
  LaTeX errors, 0 undefined references/citations, 0 overfull boxes, 8 figures,
  0 tables, 24 cited references. Two underfull `\vbox` warnings remain from
  float page breaks; `qpdf` is not installed on this host.
- `plots/check_text_numbers.py` latest output: `violations: 0`, `ignored
  matches: figure/table=0, config=1, bibliography=0, comment=0`, `exempted
  config lines: 16` (all in Setup). The checker ignores balanced `\todo{...}`
  blocks.

## Plot pipeline and next-six output layout

`plots/make_figures.py` reads `data/manifest.json` (schema version 2). Optional
entries are skipped when their normalized source files are absent; missing
sources for an active figure raise an error.

`plots/extract_campaign.py` accepts the next-six campaign output layout:

```
~/th/fc/out-next-six-<H8>/0N-*/results/case-checkpoints/*.tar.gz
```

Role matching uses output directory names, so any `0N-*` ordering under
`out-next-six-<H8>` works: `w1a`/`w1b`, `w3a`/`w3b`, `sui_restore_native` (or
`w2n`), and `sui_restore` (or `w2`). It normalizes W1/W3 case
`paper_result.json` phases into `w1-rows.json` / `w3-rows.json` (reading value
size from `--write-size` or the case id, and latency/throughput fields from the
raw phases), and extracts restore bundles as `w2-*.json` / `w2n-*.json`
(time series, run summary, phase timing, summarized phase events, case
summary). Only small JSON files are written locally.

Run it on the laptop against the desktop output root:

```bash
/home/hybr1d/Desktop/PDM/TideHunter/.venv/bin/python plots/extract_campaign.py \
  --remote-out-root ~/th/fc/out-next-six-<H8>
/home/hybr1d/Desktop/PDM/TideHunter/.venv/bin/python plots/make_figures.py
```

The extractor also accepts `--out-root /local/out-next-six-<H8>` and
`--only w1a,w1b,w3a,w3b,w2,w2n` when pairs finish incrementally.

### Current data and removed data

- **Current Sui restore stand-in:** the five-owner distributed restore (W2,
  `SUIR-restore-r0-3d483b89d92f20d07ee6`) and native twin (W2N,
  `SUIRN-restore-r0-2385719011dd5b00a6f0`) at `4fd49a77`, extracted from
  `~/th/fc/out-next-w2w2n-4fd49a77/01-fair_sui_restore` and
  `02-fair_sui_restore_native` into `data/w2-*.json` and `data/w2n-*.json`.
  Memos: `~/th/evidence/fleetops/w2-4fd49a77-restore-result.md` and
  `w2n-4fd49a77-restore-result.md`. This is a stand-in only; regenerate from the
  same-revision next-six W2/W2N outputs when they land.
- **Dropped cec86c89 4 KiB data:** removed `data/w1-4k-rows.json`,
  `data/w3-native-rows.json`, and the old generated figures that depended on
  them (`teaser.pdf`, `eval-read-cost.pdf`, `eval-scaling.pdf`,
  `eval-batched-reads.pdf`, `eval-after-write.pdf`). The paper now marks those
  read/write evaluations as pending TODOs until `w1-rows.json` and
  `w3-rows.json` come from the next-six campaign.
- **Separate GCP floor controls:** `data/floor-ssd-qd1.csv`,
  `data/floor-nvmeof-read-interrupt.json`, and
  `data/floor-nvmeof-read-polled.json` remain for the pending 4 KiB
  remote-read-cost figure. They come from separate GCP runs on the same machine
  class and region; the local SSD floor has three repetitions.
- **Memory gauges:** the 4fd49a77 restore time series has process RSS/HWM and
  host memory info but no `index`, `overlay`, or `allocator` component gauges.
  `plots/make_figures.py` has an optional `memory` plot that will generate
  `eval-memory.pdf` once those gauges appear; until then the paper carries a
  visible memory TODO.

## Chart direction-of-goodness markers

`mark_better()` in `plots/make_figures.py` places an arrow-and-text label
inside every chart panel near its metric axis: `↑ higher is better` for
throughput/rate metrics and `↓ lower is better` for latency and duration
metrics. Input axes (callers, keys per call, value size, elapsed time) and
diagrams have no marker.

| Figure | File | Label | Page | Markers |
|---|---|---|---|---|
| 1 | inline TikZ | `fig:evolution` | 4 | None (diagram) |
| 2 | `figures/architecture.pdf` | `fig:arch` | 5 | None (diagram) |
| 3 | `figures/write-path.pdf` | `fig:wpath` | 7 | None (diagram) |
| 4 | `figures/read-path.pdf` | `fig:rpath` | 8 | None (diagram) |
| 5 | `figures/recovery.pdf` | `fig:recov` | 9 | None (diagram) |
| 6 | `figures/relocation.pdf` | `fig:reloc` | 10 | None (diagram) |
| 7 | inline TikZ | `fig:packing` | 12 | None (diagram) |
| 8 | `figures/eval-sui-restore.pdf` | `fig:sui-restore` | 16 | Phase-duration panel: ↓ lower is better; insertion and verification rate panels: ↑ higher is better; time axes unmarked |

Pending optional figures (generated automatically by `make_figures.py` when
their normalized sources exist): `eval-read-cost.pdf` (4 KiB latency vs floors,
↓ lower is better), `eval-scaling-1k.pdf`, `eval-scaling-4k.pdf`,
`eval-scaling-16k.pdf` (top throughput ↑ higher is better, bottom latency ↓
lower is better), `eval-batched-reads.pdf` (left keys/s ↑ higher is better,
right latency ↓ lower is better), `eval-after-write.pdf` (left throughput ↑
higher is better, middle/right latency ↓ lower is better), and
`eval-memory.pdf` (memory components, ↓ lower is better).

## TODO list

Every visible `\todo{}` in `main.tex`, in section order:

1. **Optimistic lookup ablation** — cold-cell optimistic lookup latency and
   device bytes read versus a loaded cell or full-cell load (distributed
   five-owner, 4/16 KiB values, 16 callers, GCP); no figure yet.
2. **Recovery-time scaling** — recovery time versus WAL suffix/log size and
   snapshot interval (single-owner distributed and five-owner reopen,
   native/synchronous tiers, GCP); no figure yet.
3. **Relocation/index-flush stalls** — foreground read/write throughput and
   p50/p99 latency during background relocation or index flushing versus idle
   (five-owner distributed, 4/16 KiB, 16 callers, GCP); no figure yet.
4. **Packed versus unpacked write amplification** — device bytes written per
   value byte across 512 B, 1 KiB, 4 KiB, 16 KiB (five-owner distributed and
   native twin, page-cache/synchronous tiers, GCP), including single/16-caller
   write latency; no figure yet.
5. **Pre-written WAL and acknowledgement tiers** — device metadata writes and
   write latency with pre-written versus runtime-allocated WAL files, and write
   throughput/p99 across page-cache vs synchronous tiers (distributed/native,
   4/16 KiB writes, 16 callers, GCP); no figure yet.
6. **Publication combining and parallel publication** — write throughput and
   p50/p99 latency with publication combining on/off and parallel publication
   versus a single publisher (distributed vs native, 4/16 KiB writes, 16
   callers, GCP); no figure yet.
7. **Read-lane ablation** — read throughput and p50/p99 latency with 8 versus
   16 read lanes, plus coalescing and inline execution on/off (five-owner
   distributed, 1/16/64 callers, 4/16 KiB reads, GCP); no figure yet.
8. **Namespace prefetch/late arrival** — write latency and completion after
   owner reconnect or late namespace arrival with tier-aware prefetch on/off
   (five-owner distributed, 4/16 KiB writes, 16 callers, GCP); no figure yet.
9. **Memory-bound verification** — peak coordinator and owner memory across
   caller counts and cache caps (distributed and native, 4/16 KiB, GCP); no
   figure yet.
10. **Same-revision multi-size GCP campaign** — populate 1/4/16 KiB figures
    (distributed five-owner and native twin; 4+16 KiB and 1 KiB arms; GCP
    `z4m-highmem-16`, same engine revision) with read/write/mixed sweeps,
    throughput, p50/p99 latency, and device bytes per value byte. **(rerun
    data pending)**
11. **Remote-read-cost figure** — 4 KiB local SSD QD1, NVMe-oF QD1 interrupt
    and polled floors, native and distributed single-caller reads; p50/p99
    latency; GCP with separate floor controls. **(rerun data pending)**
12. **1/4/16 KiB caller-scaling figures** — read, write, and 50/50 mixed
    workloads, distributed five-owner and native twin, throughput and
    p50/p99 latency plus device bytes/value byte, GCP same-revision campaign.
    **(rerun data pending)**
13. **Batched-read figure** — 4 KiB (and additional available sizes), keys per
    call 1/4/16/64, distributed and native, aggregate keys/s and per-call
    p50/p99 latency, 16 callers, GCP. **(rerun data pending)**
14. **Read-after-write figure** — 4 KiB (and additional available sizes),
    16-caller reads before/after a heavy write phase on the same cell,
    distributed and native, throughput and p50/p99 latency, GCP. **(rerun
    data pending)**
15. **Regenerate distributed-vs-native Sui restore** — from the same-revision
    W2/W2N next-six outputs (epoch-1287 snapshot, phase durations, insertion
    and verification rates, GCP). **(rerun data pending)**
16. **Component-memory figure** — index, overlay, and allocator memory over
    restore elapsed time for distributed five-owner and native restores
    (epoch-1287 snapshot, GCP); current stand-in data lack these gauges.
    **(rerun data pending)**

## Notes and remaining limitations

- The unified GCP read/write campaign is pending; until it lands, the paper's
  only measured result is the distributed-versus-native Sui restore comparison.
- Current restore data are the `4fd49a77` stand-in; the same-revision next-six
  W2/W2N outputs will replace them.
- The old supervisor brief v5 material was used only as system-description
  input for the pre-page-12 content; all codebase references, file paths,
  revision identifiers, PRs, history, and measured numbers were removed from
  the manuscript. Related-work metadata follows RefScout's verified report.
