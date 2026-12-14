# Supervisor brief, 13 December 2026

`main.pdf` is the brief. It reports the fair campaign that closed on
13 December 2026: 191 cells (99 distributed, 92 native) at USD 154.06, one
repetition per cell, the same host type, acknowledgement contract and
per-cgroup memory cap on both arms. It covers the method and the option-D cut,
campaign B as the unrestricted case, the fair results for Q1, Q2, Q5, Q6,
packing, owner scaling and memory, the measured gap decomposition, what frame
packing changes, the engine and harness defects fixed, the ranked closable items,
and the open defects with the planned next window.

The brief also reports the windows that followed: diag1 (one repetition), R1b
(three repetitions per cell) and the parallel regime at 349--360~GB. The
campaign total is USD 326.96 of the USD 400 cap. Section 9 gives the fixes
measured on GCP, Section 5 the parallel regime, and Section 12 the updated
conclusions and the open items.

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
`evidence/campaign-b-report.md` by header signature, parses the one footprint
sentence that is prose rather than a table, copies the pack matrix and the gap
decomposition, and writes `data/*.csv` with the source line of every row.
`inputs.json` records source and output SHA-256 hashes. It fails when a table,
row or footprint sentence is missing.

`make_tables.py` resolves every number macro from `data/*.csv`. The selector,
aggregation and format of each macro are in `numbers-spec.json`; the tables are
`tab-*.tex`. `plot_fair.py` writes the eight vector figures and `evidence.json`,
which records every plotted value, the source hash, the minimum font size and
the figure width.

`verify_brief.py` imports no generator. It re-parses the source tables, checks
the extracted CSVs row by row, recomputes all macros from `numbers-spec.json`,
checks the figure manifests and their data hashes, checks the superseded marker,
and checks the compiled PDF: page count, no unresolved macro or reference, every
used macro value present, and the required section titles. It accepts the brief
at 25 pages and 2,726 value checks.

## Files and evidence

| Files | Use |
|---|---|
| `evidence/RESULTS.md` | Report of record, 2,503 lines, SHA-256 `7832550b...57f6`. The source of every measured value, including diag1, R1b and the parallel regime. |
| `evidence/campaign-b-report.md` | Campaign B final report, 11 December 2026. The unrestricted case. |
| `evidence/PACK.md`, `evidence/pack-pairs.csv` | Pack analysis and its 14-row matched-pair matrix. |
| `evidence/GAPS.md`, `evidence/gap-decomposition.csv` | Gap decomposition, regimes, the corrected 1 KiB footprint and the ranked closable list. |
| `evidence/KERNEL-PATH.md` | Source trace of the initiator and target kernel path, the fio floors and the stage trace. |
| `evidence/SPIN-AB.md` | Desktop and GCP hand-off spin A/B, with CPU per operation. |
| `evidence/PARALLEL-PLAN.md` | Plan, matrix and spend of the parallel regime. |
| `evidence/perftest-1024.txt` | Extracted perftest 1,024 B rows (verbs read and send) with source and column note. |
| `evidence/LAUNCH-PLAN.md`, `evidence/CAMPAIGN-LOG.md`, `evidence/REHEARSAL-FINAL.md` | Option-D cut, window log and rehearsal record. |
| `evidence/w4-k-*.md` | Campaign B kv-research and same-memory raw tables. |
| `data/*.csv` | 47 extracted tables, one row per source row, with `source_line`. |
| `numbers.tex`, `numbers-spec.json` | 380 number macros and their exact selectors. |
| `tab-*.tex` | 19 generated tables. |
| `figures/*.pdf`, `evidence.json` | Eight vector figures and their plotted values. |
| `main.tex`, `section-*.tex`, `macros.tex` | Brief source. |
| `rendered/p-*.png` | Page renders at 100 dpi. |

## Limits

One repetition per cell in the fair campaign and the parallel regime; R1b has
three repetitions per cell and exact nearest-rank percentiles. No confidence
interval. The fair-campaign dataset is a 4,194,304-key memory-scaled replica in
a 16 GiB cgroup, not the paper's 1 TB on 256 GB. Per-cgroup caps are equal;
aggregate memory is 32, 48 or 96 GiB distributed against 16 GiB native. The
parallel regime uses 349--360 GB with 112 GiB, 80 GiB per owner and 350 GiB caps.
At one owner the 64 B-1 KiB lease exactly fills the 16 GiB cap and reads reach
the device; at two and five owners they do not. Q6 in the fair campaign is
`exploratory` and native runs a 5 s gate against 60 s distributed; the R1b and
parallel replay rows are requalified as completed. Response p99 at the open-loop
ladder is the generator's scheduling floor on both arms. RF1 page-cache
acknowledgement only; no fsync, failover or NAND-service claim. The 1 KiB
distributed miss of 0.63 rests on one 4 KiB read per miss; the case has no
per-miss read counter.
