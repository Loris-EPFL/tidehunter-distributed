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
3. A single-node series that reads the keys of a batch in parallel goes into
   `data/batch-parallel-rows.json` (rows as in `w3-rows.json`, workload
   `read-batch-k16-c16`). The batched-read panels then use it, and
   `make_numbers.py` defines `p.<size>.<workload>.*`. The build of `main.tex`
   then stops on purpose: the batched-read paragraph, its figure caption and its
   answer describe the sequential series and must be rewritten and approved
   first. Remove the check after that.
4. Comparison with other stores: `plots/extract_comparison.py --nov10
   <curve-runs.csv> --memory <cross-figure-manifest-v3.json> [--new <merged.csv>]`
   writes `data/comparison-rows.json` with the SHA-256 of every source, and
   `make_figures.py` then draws `figures/eval-compare-{read,write,batch}.pdf`. The
   New rows carry `set=new` and the labels `th_distributed`, `th_single` and, for
   the batched reads of single-node TideHunter in parallel,
   `native_parallel_get`; the build stops if the text describes another way of
   reading than the rows name. The
   subsection is built only with `\def\withcomparison{}`; turn it on in
   `main.tex` once the Distributed TideHunter rows are in.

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

The mechanism descriptions and diagrams were checked against the main line
`w4/e2a-measurement` at `70179a897`.
