# Distributed TideHunter paper

Single-column USENIX-style research paper on Distributed TideHunter. The
manuscript follows the structure of the original Tidehunter paper
(`arXiv:2602.01873v2`). Mechanism sections describe the main line
(`w4/e2a-measurement`); the evaluation uses the campaign of 23/24 December
2026, whose engine revisions the text states per group of runs. Claims without
data carry visible red `\todo{}` notes.

## Build

- Style file: `usenix-2020-09.sty` (unmodified USENIX style file,
  SHA-256 `2278c83173e084a00fcf76d3227acb971f5137ecea993a5b4e13a9b2bd67b45e`,
  from <https://www.usenix.org/sites/default/files/usenix-2020-09.sty>).
- Document class `article` with the USENIX style, switched to `\onecolumn`.
- Build from this directory:
  `latexmk -pdf -interaction=nonstopmode -halt-on-error main.tex`.
- `plots/check_text_numbers.py` must report `violations: 0`: the text types no
  measured number. It uses `\val{key}` from `tables/numbers.tex` and the
  generated tables; an unknown key stops the build.

## Data and figures

1. `plots/extract_campaign.py --evidence-root <evidence-2026-12-24>` reads the
   raw case archives and build manifests of the campaign and writes `data/`:
   - `w1-rows.json`, `w3-rows.json`: 1, 4 and 16 KiB read/write pair,
     distributed and single-node;
   - `wc-rows.json`: 4 and 16 KiB with the in-capsule write setting;
   - `cases.json`: per case dataset, reopen times, binary and engine revision;
   - `restores.json`: the five Sui restores with phase milestones, progress
     samples and the jemalloc heap statistics of the diagnostic run.
   The engine revision of each run comes from its build manifest. Allocator and
   restore batch size are declared in the script with their source.
2. `plots/make_figures.py` writes `figures/eval-*.pdf` and runs
   `plots/make_numbers.py`, which writes `tables/`.

The evidence folder is `checkpoint-work/research/evidence-2026-12-24/` of the
project root; it is not part of this repository. Use the project virtual
environment (`.venv/bin/python`, matplotlib and numpy).

The mechanism diagrams are TikZ files in `figures/`.

## Open TODOs (in the text)

| Section | Missing evidence |
|---|---|
| Optimistic lookup | cold-cell lookup latency and device bytes against a loaded cell |
| Crash recovery | recovery time against WAL suffix length and snapshot interval (only reopen times between workloads exist) |
| Relocation | foreground latency during relocation or index flushing |
| Packing | bytes the SSDs wrote after writeback, both arms (counters were read at the end of each window) |
| Grouping | isolated effect of grouping and of the two-owner choice |
| Memory bounds | peak memory against configured limits |
| Single operations | fio device floor on the same hosts and setup as the campaign |
| Batched calls | batch sizes 4 and 64; a single-node arm that reads concurrently |
| Sui restore | memory by component over time for both arms |
