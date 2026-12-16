# Distributed Tidehunter: architecture and controlled comparison with single-node Tidehunter

`main.pdf` is the report. It follows the Tidehunter paper's progression: abstract, introduction,
background and design principles, architecture, resource management, implementation, experimental
evaluation (seven questions), related work, limitations and future work, conclusion and a short
provenance paragraph. The abstract and all sections before the evaluation contain no numbers and no
quantities written as digits; the evaluation and conclusion carry the measured numbers through the
generated macro pipeline. There are no tables: every result is a figure or a diagram.

The comparison keeps the page-cache acknowledgement contract of single-node Tidehunter (append to the
page cache, background sealing and syncing at WAL fragment finalization, replication one, optional
synchronous tier not evaluated). It covers the equal per-role memory fair matrix, the equal-host packed
round at three value sizes (one, four and sixteen KiB) and the scale-up reference against one larger
single host, plus a Sui mainnet replay and a contract-labelled external-store comparison.

## Regenerate

From this directory:

```sh
PY=/home/hybr1d/Desktop/PDM/TideHunter/.venv/bin/python
$PY -B build_fair_inputs.py
$PY -B make_tables.py
$PY -B plot_fair.py
$PY -B make_diagrams.py
latexmk -pdf -interaction=nonstopmode -halt-on-error main.tex
$PY -B verify_brief.py
rm -f main.aux main.bbl main.blg main.fdb_latexmk main.fls main.out main.log
rm -rf rendered && mkdir rendered && pdftoppm -png -r 100 main.pdf rendered/p
```

`build_fair_inputs.py` parses the source reports and the packed-wide case results into `data/*.csv`
with one-based source lines, and records SHA-256 hashes of inputs and outputs in `inputs.json`. The
packed-wide round is extracted from the six raw case result JSONs, the two comparison CSVs, matrices
and configuration specifications copied into `evidence/`.

`make_tables.py` writes only `numbers.tex` and `numbers-spec.json`; it no longer generates tables.
`plot_fair.py` writes the seven result figures (`service`, `concurrency`, `parallel`, `packing`,
`writes`, `replay`, `cross-store`) and `evidence.json`; `make_diagrams.py` writes the design diagrams
(`motivation`, `evolution`, `architecture`, `write-path`, `read-path`, `recovery`, `relocation`).
`verify_brief.py` imports no generator: it re-parses the source tables, checks extracted CSVs and
packed-wide rows against the raw case results, recomputes every macro, checks figure manifests and
hashes, enforces the no-table rule, checks that the abstract and all pre-evaluation sections contain no
digits, checks that each evaluation question has one figure, and checks the compiled PDF for unresolved
macros, required structure and forbidden terms.

## Files

`evidence/` holds the campaign reports, comparison CSVs, raw packed-wide case results, matrices and
configuration specifications. `data/` holds extracted tables with source lines. `numbers.tex` and
`numbers-spec.json` hold the numeric macros and selectors. `sec-*.tex`, `main.tex` and
`references.bib` hold the report source and bibliography. `figures/` holds vector figures and diagrams.
`rendered/p-*.png` holds page renders at 100 dpi.

## Scope and open items

The evaluation answers seven questions: single-call cost and its decomposition; concurrency scaling;
scale-out beyond one host's memory and the larger single host; frame packing, owner footprint and
cache residency; why small writes favour the single host; Sui mainnet replay; and a contract-labelled
comparison with other distributed key-value stores. The equal-memory device-tier evaluation is not in
this revision and no placeholder section is included.

Known limits: one repetition per packed-round row, a memory-scaled fair replica rather than the
single-node paper's full dataset, per-role rather than aggregate memory equality, client-limited
open-loop top rungs, page-cache acknowledgement only, limited packed-versus-unpacked provenance across
campaigns, different native and distributed replay gates, and external stores from different fleets
and dates. The packed-recovery defect found during the packed-round review is discussed in the
recovery and implementation sections and in limitations.
