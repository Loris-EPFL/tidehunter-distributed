# Distributed Tidehunter: technical report, December 2026

`main.pdf` is the paper-style technical report on Distributed Tidehunter. It follows the
Tidehunter paper's progression: abstract, introduction, background and design principles
(including the design evolution), architecture (overview, write and read paths, snapshots,
crash recovery), resource management, implementation, experimental evaluation (seven
questions, Sui mainnet replay, cross-store comparison and cross-store sweeps), related
work, limitations and future work, conclusion, and a short data/reproducibility paragraph.

The abstract and every section before the evaluation contain no digits or measured
quantities. The report contains no tables. The comparison keeps the page-cache
acknowledgement contract of single-node Tidehunter (append to the page cache, background
sealing and syncing at WAL fragment finalization, replication factor one, optional
synchronous tier not evaluated). Frame packing is the default for the page-cache tier. The
packed-recovery defect found in the packed-round review is described in the recovery and
implementation sections and in limitations.

## Regenerate

From this directory:

```sh
PY=/home/hybr1d/Desktop/PDM/TideHunter/.venv/bin/python
$PY -B build_fair_inputs.py
$PY -B build_cross_inputs.py
$PY -B make_tables.py
$PY -B plot_fair.py
$PY -B plot_cross.py
$PY -B make_diagrams.py
latexmk -pdf -interaction=nonstopmode -halt-on-error main.tex
$PY -B verify_brief.py
rm -f main.aux main.bbl main.blg main.fdb_latexmk main.fls main.out main.log
rm -rf rendered && mkdir rendered && pdftoppm -png -r 100 main.pdf rendered/p
```

`build_fair_inputs.py` extracts the current fair-campaign, parallel, packed-wide, replay
and external-store comparison tables into `data/` with source lines and hashes in
`inputs.json`. `build_cross_inputs.py` extracts the 10 November external-store series
from `evidence/nov10/` into `data/cross_ext.csv` and combines them with the matched
current page-cache cells in `data/cross_current.csv`, `data/cross_score.csv` and
`data/cross_coherence.csv`. `make_tables.py` writes only `numbers.tex` and
`numbers-spec.json`. `plot_fair.py` writes the seven result figures and `evidence.json`;
`plot_cross.py` writes the eight redrawn cross-store figures and adds them to
`evidence.json`; `make_diagrams.py` writes the seven design diagrams. `verify_brief.py`
imports no generator: it re-parses the source tables, checks extracted CSVs and
packed-wide rows against the raw case results, recomputes every macro, checks figure
manifests and hashes, enforces the no-table rule, checks that the abstract and all
pre-evaluation sections contain no digits and no abstract mechanism names, checks that
each evaluation question has one figure, checks every kept or redrawn 10 November figure
from `figure-decisions.json`, and checks the compiled PDF for unresolved macros, required
structure and forbidden terms.

## Files

`evidence/` holds the campaign reports, comparison CSVs, raw packed-wide case results,
matrices and configuration specifications. `evidence/nov10/` holds the 10 November
cross-store populations, curve runs, topology and size-context files carried forward for
the redrawn external series. `data/` holds extracted tables with source lines.
`numbers.tex` and `numbers-spec.json` hold the numeric macros and selectors.
`sec-*.tex`, `main.tex` and `references.bib` hold the report source and bibliography; `sec-appendix-sweeps.tex` holds the appendix cross-store sweeps.
`figures/` holds vector figures and diagrams. `rendered/p-*.png` holds page renders at
100 dpi. `figure-decisions.json` records the keep/redo/drop decision for every 10
November chart, and `table-decisions.json` records the disposition of the 10 November
tables (all results are in figures or superseded; provenance/hash tables are dropped with
a pointer in the Data and Reproducibility paragraph).

## Figure decisions for the 10 November brief

Redrawn with external series retained and current page-cache Tidehunter cells where
matched: `coherence.pdf` (external Valkey RDMA/TCP pairs only; current Tidehunter has no
matched TCP arm and is stated absent), `curves-read-c16.pdf`, `curves-write-c16.pdf`,
`curves-read32-c16.pdf`, `curves-point-read-c1.pdf`, `curves-point-put-c1.pdf`,
`scoreboard.pdf`, `others.pdf`. All other 10 November figures measured the old
synchronous-tier or old-architecture campaigns (durable components, read components,
put stall, run-7 reads/puts, sync step, run-9 compact rwc-* figures and run-10 rwc10-*
figures); they are dropped because the current engine has no matched synchronous or
old-architecture equivalent, and the current page-cache evaluation supersedes them.

New 12-13 figures added: `motivation.pdf`, `evolution.pdf`, `architecture.pdf`,
`write-path.pdf`, `read-path.pdf`, `recovery.pdf`, `relocation.pdf`, `service.pdf`,
`concurrency.pdf`, `parallel.pdf`, `packing.pdf`, `writes.pdf`, `replay.pdf` and
`cross-store.pdf`.

## Scope and open items

The evaluation answers seven questions: single-call cost and its decomposition;
concurrency scaling; scale-out beyond the memory of a host and the larger single host;
frame packing, owner footprint and cache residency; why small writes favour the single
host; Sui mainnet replay; and a contract-labelled comparison with other distributed
key-value stores. The equal-memory device-tier evaluation is not in this revision and no
placeholder section is included.

Known limits: one repetition per packed-round row, a memory-scaled fair replica rather
than the single-node paper's full dataset, per-role rather than aggregate memory equality,
client-limited open-loop top rungs, page-cache acknowledgement only, limited
packed-versus-unpacked provenance across campaigns, different native and distributed
replay gates, and external stores from different fleets and dates.
