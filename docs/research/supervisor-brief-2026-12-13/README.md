# Distributed Tidehunter: architecture and controlled comparison with single-node Tidehunter

`main.pdf` is the report. It asks when distributing Tidehunter's value storage across owner hosts
preserves or exceeds single-node performance, and answers with a controlled comparison under equal
per-role memory caps, the same page-cache acknowledgement contract (RF1, no `fsync`), the same
client and the same workloads. It contains:

- abstract and introduction;
- background: the Tidehunter storage engine and the distributed architecture (coordinator index,
  write path, read path, crash recovery, relocation, packing);
- related work with a BibTeX bibliography;
- methodology: platform, topologies, fairness rules, datasets, workloads, metrics, models and
  threats to validity;
- results: single-caller service cost and decomposition, engine mechanisms with three-repetition
  spread, concurrency, the 349--360 GB parallel regime, Sui mainnet replay, and a contract-labelled
  comparison with seven key-value stores;
- discussion, limitations, ranked future work, and an appendix with revisions, evidence hashes and
  correctness findings.

All numbers come from the evidence files under `evidence/` and the extracted tables under `data/`.
No monetary cost, spend, budget, host-hour, launch/teardown or operator narrative is part of the
report. Tidehunter is reported only in the page-cache acknowledgement tier.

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

`build_fair_inputs.py` parses the markdown tables of `evidence/RESULTS.md` and the companion
reports, extracts the pack matrix, gap decomposition, footprint prose, external-store and survey
data into `data/*.csv` with the one-based source line of every row, and records SHA-256 hashes of
inputs and outputs in `inputs.json`.

`make_tables.py` resolves every numeric macro in `numbers.tex` from `data/*.csv` using the selectors
in `numbers-spec.json`, and writes the `tab-*.tex` tables. `plot_fair.py` writes the four vector
figures and `evidence.json`, which records every plotted value, source hash, minimum font size and
figure width. `verify_brief.py` imports no generator: it re-parses the source tables, checks the
extracted CSVs row by row, recomputes every macro, checks figure manifests and hashes, and checks
the compiled PDF for unresolved macros or references, required section titles, cross-store labels
and forbidden wording.

## Files

| Files | Use |
|---|---|
| `evidence/RESULTS.md` | Report of record. Source of fair-matrix, mechanism-study and parallel-regime measurements. |
| `evidence/PACK.md`, `evidence/pack-pairs.csv` | Packing analysis and matched-pair matrix. |
| `evidence/GAPS.md`, `evidence/gap-decomposition.csv` | Single-call decomposition, footprint model and limits. |
| `evidence/KERNEL-PATH.md` | Initiator/target kernel path, fio floors and stage trace. |
| `evidence/SPIN-AB.md` | Hand-off spin trial. |
| `evidence/PARALLEL-PLAN.md` | Parallel-regime matrix and setup. |
| `evidence/gcp-kv-comparison-2026-11-03-*` | Matched 1 KiB c16 external-store run. |
| `evidence/brief-2026-11-10-*.csv` | 1 KiB c1 and 64 KiB c16 external-store medians. |
| `evidence/survey-2026-11-07-historical.json` | All-store historical curves used in Figure 10 (page-cache contract only). |
| `evidence/pack-rehearsal-lifecycle.json`, `evidence/pack-rehearsal-digest.json` | Packed 64 B rehearsal results: cycles, fill rates, digest comparison. |
| `evidence/pack-dist-1k-fill-phase-rate.jsonl` | Fill-rate trace of the 1 KiB five-owner packed fill. |
| `data/*.csv` | Extracted tables with `source_line`; source of every numeric macro and figure point. |
| `numbers.tex`, `numbers-spec.json` | Numeric macros and their exact selectors. |
| `tab-*.tex` | Generated tables. |
| `figures/*.pdf`, `evidence.json` | Figures and their plotted-value manifests. |
| `sec-*.tex`, `app-provenance.tex`, `main.tex`, `references.bib` | Report source and bibliography. |
| `rendered/p-*.png` | Page renders at 100 dpi. |

## Limits

The fair matrix and parallel regime use one repetition per distributed cell; native Q1 has three
repetitions, and the mechanism study has three per cell except noted 16-caller pairs. The fair
dataset is a 4.19 M-key memory-scaled replica under a 16 GiB per-role cap, not the paper's 1 TB on
256 GB. The parallel regime uses 349--360 GB with 112 GiB coordinator/-16, 80 GiB per owner and
350 GiB -48 page-cache caps. At one owner the 64 B--1 KiB lease exactly fills the 16 GiB cap and
reads reach the device; at two and five owners they do not. Q6 fair rows are `exploratory` (native
5 s gate against 60 s distributed); mechanism and parallel replay rows were requalified. Open-loop
response p99 is the generator's scheduling floor on both arms. The contract is RF1 page-cache
acknowledgement only: no fsync, failover or NAND-service claim. The 1 KiB distributed miss of 0.63
rests on one 4 KiB read per miss inferred from the block layout; the cell has no per-miss read
counter. External stores come from different dates, fleets and contracts, as Table 4 states.
