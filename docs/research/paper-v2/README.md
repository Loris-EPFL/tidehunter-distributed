# Distributed TideHunter paper, conference version

Two-column USENIX-format paper on Distributed TideHunter. It is self-contained:
nothing here reads from `../paper/`, which holds the version of 18 December 2026.

## Build

- Style file: `usenix-2020-09.sty` (unmodified USENIX style file, SHA-256
  `2278c83173e084a00fcf76d3227acb971f5137ecea993a5b4e13a9b2bd67b45e`, from
  <https://www.usenix.org/sites/default/files/usenix-2020-09.sty>).
- From this directory: `latexmk -pdf -interaction=nonstopmode -halt-on-error main.tex`.
- `python3 plots/check_text_numbers.py main.tex` must report `violations: 0`:
  the text types no measured number. It uses `\val{key}` from
  `data/numbers.tex`; an unknown key stops the build.

## Data and figures

1. `plots/extract_campaign.py --evidence-root <evidence-2026-12-24>` reads the
   raw case archives and build manifests and writes `data/`:
   `w1-rows.json` and `w3-rows.json` (distributed and single-node, 1, 4 and
   16 KiB), `wc-rows.json` (distributed overwrites with in-capsule data),
   `cases.json` (dataset, reopen times, revisions per case) and `restores.json`
   (the Sui restore pair). The evidence folder is
   `checkpoint-work/research/evidence-2026-12-24/` of the project root; it is not
   part of this repository.
2. `plots/make_figures.py` writes `figures/eval-*.pdf` and runs
   `plots/make_numbers.py`, which writes `data/numbers.tex`. Use the project
   virtual environment (`.venv/bin/python`, matplotlib and numpy).
3. `data/batch-parallel-rows.json` holds the single-node batched reads with
   reader threads (`read-batch-k16-c{1,16}`, width 16; `-w4` width 4; `-seq` and
   `read-c1` as controls), copied from
   `checkpoint-work/research/evidence-2026-12-24-batch/` (SHA-256
   `9d5cde5bc557ea3dbe95ad784a106d252f0c5e5c4f86f3087d4b8db92853667a`): engine
   69cf3e5c as in the first run, benchmark client 0cdac3e9, another machine of
   the same type, one run per case. The batched-read text and figure describe
   this series; the build stops without it.
4. `plots/extract_scaling.py --fleet <one owner> --fleet <three owners>
   --campaign <evidence-2026-12-24>` reads one scaling fleet per owner count and
   writes `data/scaling-rows.json` (throughput over the number of owners, every
   run kept) with the SHA-256 of every source. A fleet folder holds
   `placement.json` and `checkpoints/*.tar.gz`; the copies used are in
   `scratch/W4/scaling-evidence/` of the project root, not in this repository.
   Add the five-owner fleet with one more `--fleet`.

## Comparison with other stores

The section that compared both TideHunter systems with other key-value stores,
with its three figures and values, was removed: its results are no longer used,
and a new comparison will be planned from scratch. The last commit that has the
section is `00e95d6584`. Its data (`data/comparison-rows.json`) and extractor
(`plots/extract_comparison.py`) stay in the tree; nothing reads them.

## Page limit

`\smallfiguresfalse` in `main.tex` (or `\def\dropsmallfigures{}` on the command
line) drops the in-capsule and after-write figures; the text states their
results.

## Diagrams

The protocol and architecture diagrams are Mermaid sources in `mermaid/`,
rendered to vector PDF with Mermaid CLI 12.2.0 and the system Chrome
(`mermaid/puppeteer.json`):

    mmdc -i mermaid/architecture.mmd -o figures/architecture.pdf \
        -c mermaid/mermaid.json -p mermaid/puppeteer.json
    for n in write-path read-path recovery relocation; do
        mmdc -i mermaid/$n.mmd -o figures/$n.pdf \
            -c mermaid/mermaid-chain.json -p mermaid/puppeteer.json
    done

`mmdc` comes from `npx -p @mermaid-js/mermaid-cli@12.2.0 mmdc`. The chain
diagrams use a larger font and narrower spacing, so their text stays near 7 pt
at the text width.

## Experiment versions

| Experiment | Engine revision | Other |
|---|---|---|
| Point reads, writes, mixes, batches, reads after writes | `69cf3e5c` (both configurations) | standard system allocator |
| In-capsule writes | `12ad8173` | standard system allocator |
| Sui restore | `8ae9d54d` (both configurations) | Sui `43081fcdf6`, jemalloc |
| Throughput over owners | benchmark binary SHA-256 `dec46095…` | 16 KiB in-capsule size, both fleets |

The mechanism descriptions and diagrams were checked against the main line
`w4/e2a-measurement` at `70179a897`.
