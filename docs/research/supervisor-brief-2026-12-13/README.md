# Supervisor brief, 13 December 2026

`main.pdf` is the brief. It reports the fair campaign that closed on
13 December 2026: 191 cells (99 distributed, 92 native) at USD 154.06, one
repetition per cell, the same host type, acknowledgement contract and
per-cgroup memory cap on both arms. It covers the method and the option-D cut,
campaign B as the unrestricted case, the fair results for Q1, Q2, Q5, Q6,
packing, owner scaling and memory, the measured gap decomposition, what frame
packing changes, the engine and harness defects fixed, the ranked closable items, and
the open defects with the planned next window.

The brief supersedes the 10 November 2026 brief for the distributed-against-native
decision. That directory now carries `SUPERSEDED.md`; its run-7, run-8, run-9 and
run-10 stage measurements remain the detailed one-call evidence and are not
regenerated here.

## Regenerate

From this directory:

```sh
PY=/home/hybr1d/Desktop/PDM/TideHunter/.venv/bin/python
$PY -B build_fair_inputs.py
$PY -B make_tables.py
$PY -B plot_fair.py
latexmk -pdf -interaction=nonstopmode -halt-on-error main.tex
$PY -B verify_brief.py
```

`build_fair_inputs.py` parses the markdown tables of `evidence/RESULTS.md` and
`evidence/campaign-b-report.md` by header signature, copies the pack matrix and
the gap decomposition, and writes `data/*.csv` with the source line of every row.
`inputs.json` records source and output SHA-256 hashes. It fails when a table or
row is missing.

`make_tables.py` resolves every number macro from `data/*.csv`. The selector,
aggregation and format of each macro are in `numbers-spec.json`; the tables are
`tab-*.tex`. `plot_fair.py` writes the seven vector figures and `evidence.json`,
which records every plotted value, the source hash, the minimum font size and
the figure width.

`verify_brief.py` imports no generator. It re-parses the source tables, checks
the extracted CSVs, recomputes all macros from `numbers-spec.json`, checks the
figure manifests and their data hashes, checks the superseded marker, and checks
the compiled PDF: page count, no unresolved macro or reference, every used macro
value present, and the required section titles. It accepts the brief at 19 pages
and 784 value checks.

## Files and evidence

| Files | Use |
|---|---|
| `evidence/RESULTS.md` | Final fair-campaign report, 1,529 lines, SHA-256 `a6a5a622...e240`. The source of record for every fair value. |
| `evidence/campaign-b-report.md` | Campaign B final report, 11 December 2026. The unrestricted case. |
| `evidence/PACK.md`, `evidence/pack-pairs.csv` | Pack analysis and its 14-row matched-pair matrix. |
| `evidence/GAPS.md`, `evidence/gap-decomposition.csv` | Gap decomposition, regimes and the ranked closable list. |
| `evidence/perftest-1024.txt` | Extracted perftest 1,024 B rows (verbs read and send) with source and column note. |
| `evidence/LAUNCH-PLAN.md`, `evidence/CAMPAIGN-LOG.md`, `evidence/REHEARSAL-FINAL.md` | Option-D cut, window log and rehearsal record. |
| `evidence/w4-k-*.md` | Campaign B kv-research and same-memory raw tables. |
| `data/*.csv` | Extracted tables, one row per source table row, with `source_line`. |
| `numbers.tex`, `numbers-spec.json` | 103 number macros and their exact selectors. |
| `tab-*.tex` | 14 generated tables. |
| `figures/*.pdf`, `evidence.json` | Seven vector figures and their plotted values. |
| `main.tex`, `section-*.tex`, `macros.tex` | Brief source. |
| `rendered/p-*.png` | Changed-page renders at 100 dpi. |

## Limits

One repetition per cell; exact nearest-rank percentiles; no confidence interval.
The dataset is a 4,194,304-key memory-scaled replica in a 16 GiB cgroup, not the
paper's 1 TB on 256 GB. Per-cgroup caps are equal; aggregate memory is 32, 48 or
96 GiB distributed against 16 GiB native. At one owner the 64 B-1 KiB lease
exactly fills the cap and reads reach the device; at two and five owners they do
not. Q6 is `exploratory` and native runs a 5 s gate against 60 s distributed.
Every fair cell ran the D publication arm. Response p99 at the open-loop ladder
is the generator's scheduling floor on both arms. RF1 page-cache acknowledgement
only; no fsync, failover or NAND-service claim.
