# Distributed TideHunter paper

Working LaTeX source for the Distributed TideHunter research paper. This branch ports
the supervisor brief v5 content into the USENIX conference template without rewriting
the text (step 1). Every section, table, listing, equation, figure, and caption is copied
from v5; only layout and structural markup were adapted. The abstract and bibliography
are placeholders for the later rewrite.

## Template provenance

- Style file: `usenix-2020-09.sty` (unmodified).
- Source page: <https://www.usenix.org/conferences/author-resources/paper-templates>.
- Direct file: <https://www.usenix.org/sites/default/files/usenix-2020-09.sty>.
- SHA-256: `2278c83173e084a00fcf76d3227acb971f5137ecea993a5b4e13a9b2bd67b45e`.
- Document class: `\documentclass[letterpaper,twocolumn,10pt]{article}`; two columns,
  10 pt, US letter. The USENIX style file sets the margins (0.75" sides, 1" top and
  bottom, 0.33" gutter).
- Downloaded: 2026-12-17.

## Source content provenance

- Repository: `Loris-EPFL/tidehunter-distributed`.
- Source commit: `657145db02682bf1aa705a12fd95d02c5f053e02` (newest commit carrying v5;
  branch `origin/docs/supervisor-brief-v4`; `origin/docs/supervisor-brief-v5` at
  `ee921a92` is older).
- Source document: `docs/research/supervisor-brief-v5/main.tex` (1701 lines, 19 sections).
- Figures: `docs/research/supervisor-brief-v5/figures/` copied byte-identical into
  `figures/` (PDF and PNG files). Per the v5 README, the 12 referenced `figures/*.pdf`
  plots and diagrams are the unchanged v4 figures (the v4 plot pipeline and mermaid
  diagrams were not rerun). The two v5 TikZ figures (`fig:paths` and `fig:slotstate`)
  remain inline in `main.tex` and are not in `figures/`.
- The v5 README was read for figure provenance and build notes.
- The source `data/`, `plots/`, and `mermaid/` directories were not copied into this
  directory. Section 19 paths that refer to `data/v5-sources/` and related session paths
  are unchanged from the brief and resolve only in the source commit.
- RefScout's verified reference list for the later bibliography step is at
  `local://refscout-report.md`.

## File layout

- `main.tex`: the paper source.
- `usenix-2020-09.sty`: unmodified USENIX style file.
- `figures/`: the v5 figure directory, copied byte-identical.
- `references.bib`: empty placeholder, hooked up with `\bibliographystyle{plain}` and
  `\bibliography{references}`.
- `main.pdf`: the built PDF.
- `README.md`: this file.

## Port changes (layout only)

- Replaced the A4 single-column preamble with the USENIX template preamble. Removed the
  `geometry` margins, `lmodern`, `float`, `placeins`, the brief's `\parindent=0pt` and
  `\parskip=6pt`, and the brief's float-fraction and float-count overrides. The template
  controls margins, fonts, and paragraph style. Kept `\emergencystretch=3em` to reduce
  overfull lines.
- The template already loads `fontenc`, `inputenc`, `pslatex`, `microtype`, `cite`,
  `breakurl`, `url`, `xcolor`, and `hyperref`. Kept only the additional packages that the
  content needs: `graphicx`, `amsmath`, `booktabs`, `tabularx`, `array`, `listings`,
  `tikz` (with `arrows.meta`, `positioning`, `fit`, `backgrounds`, `calc`), and `xurl`.
  Did not reload `hyperref` or `microtype`; set the PDF title with `\hypersetup`.
- Added the temporary title "Distributed TideHunter: Architecture and Performance
  Overview", the placeholder author `Loris Tran` (EPFL), `\date{}`, and an empty
  `\begin{abstract}...\end{abstract}` placeholder.
- Converted every `\section*{N. Title}` to numbered `\section{Title}` (automatic numbers
  1--19) and added `sec:*` labels. Converted the numbered subsections
  (`14.1--14.3` and `16.1--16.12`) to `\subsection` with labels; left the unnumbered
  subsections in Sections 10--12 as `\subsection*`. Kept all existing labels and added
  labels to the tables that lacked them (`tab:ladder`, `tab:pp-ab`,
  `tab:published-systems`).
- Promoted all 12 `\inlinefig` figures and the two inline TikZ figures to `figure*`, all
  four tables to `table*`, and all six code listings to `\begin{lstlisting}[float=*]`.
  `\inlinefig` now uses `\textwidth`. Floats use top-only placement (`[!t]` and
  `floatplacement=!t`) to keep them in order without dedicated float pages.
- Removed the 15 `\clearpage` and 3 `\FloatBarrier` commands from the single-column
  brief so that the two-column text flows continuously.
- Split the 48-byte versioned-position display equation and the acknowledgement display
  equation into `gathered` rows so that they fit a column. Added `\allowbreak` inside two
  long identifiers (`k_inline_reads_share_one_lane_without_the_worker` and
  `a_corrupt_member_frame_fails_the_whole_reduced_batch`) to prevent column overflow.
  No characters, numbers, or wording were changed.
- Disabled the typewriter `--` ligature with
  `\DisableLigatures[-]{encoding=T1,family=tt*}` so that CLI flags and code tokens such as
  `--skip` render as two literal hyphens; en dashes in normal text are unchanged.
- Connected the empty `references.bib` with `\bibliographystyle{plain}` and
  `\bibliography{references}` before `\end{document}`.

A diff against the v5 `main.tex` shows only the structural and layout changes listed
above; the body text, numbers, captions, tables, equations (apart from the row splits),
and listings are otherwise unchanged.

## Build

From this directory:

```bash
latexmk -pdf -interaction=nonstopmode -halt-on-error main.tex
```

Final local build (2026-12-17):

- PDF: `docs/research/paper/main.pdf`, 25 pages, US letter (`612 x 792` pt).
- 0 LaTeX errors and 0 undefined references.
- 0 overfull hboxes (therefore none above 10 pt).
- 1 overfull vbox of 3.6985 pt (`\output is active`); 150 underfull hboxes, all
  cosmetic (loose lines caused by long monospace and `\path` tokens in narrow columns).
- Template warnings: `breakurl` with pdfLaTeX, `microtype` nonfrenchspacing, and the
  expected empty `thebibliography` warning from the placeholder bibliography.
- The page count decreased from the brief's 30 pages because of the two-column layout.

## Figures and tables

All figures use `figure*` and all tables use `table*`; every entry below has double-column
placement. The 12 PDF figures are included from `figures/`; Figures 13 and 14 are the
inline TikZ figures from Section 14.

| # | Label | Source | Topic | Page | Placement |
|---|---|---|---|---|---|
| Figure 1 | `fig:arch` | `figures/architecture.pdf` | System architecture | 3 | double column |
| Figure 2 | `fig:wpath` | `figures/write-path.pdf` | Write path | 5 | double column |
| Figure 3 | `fig:rpath` | `figures/read-path.pdf` | Read path | 5 | double column |
| Figure 4 | `fig:recov` | `figures/recovery.pdf` | Crash recovery | 6 | double column |
| Figure 5 | `fig:reloc` | `figures/relocation.pdf` | Relocation and file retirement | 7 | double column |
| Figure 6 | `fig:smallvals` | `figures/small-values.pdf` | Write amplification | 7 | double column |
| Figure 7 | `fig:writeeng` | `figures/write-engine.pdf` | Parallel write throughput | 8 | double column |
| Figure 8 | `fig:replay` | `figures/replay.pdf` | Sui database replay | 8 | double column |
| Figure 9 | `fig:xwrites` | `figures/cross-writes.pdf` | Cross-store writes | 10 | double column |
| Figure 10 | `fig:xreads` | `figures/cross-reads.pdf` | Cross-store reads | 11 | double column |
| Figure 11 | `fig:pair` | `figures/pair.pdf` | Single-vs-distributed comparison | 12 | double column |
| Figure 12 | `fig:hist` | `figures/historical-all-stores.pdf` | Multi-store baseline | 13 | double column |
| Figure 13 | `fig:paths` | inline TikZ | Single-host vs distributed write paths | 17 | double column |
| Figure 14 | `fig:slotstate` | inline TikZ | Sequencer slot state machine | 18 | double column |

| # | Label | Section | Topic | Page | Placement |
|---|---|---|---|---|---|
| Table 1 | `tab:pair` | 12.1 | Single-vs-distributed benchmark contract | 10 | double column |
| Table 2 | `tab:ladder` | 16.3 | Concurrency ladder | 20 | double column |
| Table 3 | `tab:pp-ab` | 16.11 | Parallel-publication confirmation A/B ratios | 23 | double column |
| Table 4 | `tab:published-systems` | 17 | Comparison with published systems | 24 | double column |

The six code listings in Section 14 (14.1--14.3) are double-column `lstlisting[float=*]`
floats with top placement; they appear on pages 14--17 and have no captions, as in the
v5 source.

## Two-column readability flags for the rewrite

- Table 4 is dense at `\scriptsize` and spans both columns. It is readable at 100 dpi,
  but the rewrite should check its print legibility or decide whether to shorten cells.
- The methodology and host boxes in Sections 8 and 16 remain single-column `minipage`
  boxes because they were not converted to double-column floats. They fit a column at
  `\small`; long monospace and `\path` tokens create loose lines.
- Code listings are full-width top floats without captions, so they can appear at the top
  of a page before the paragraph that discusses them (reading order is preserved). If
  the rewrite adds listing captions or cross-references, add them to the listing floats.
- All figures and tables use double-column placement. If the final paper wants
  column-width data figures, the plots need to be regenerated or resized for a narrower
  column.
- The source brief's Session/data paths and repository-relative paths in Section 19 are
  unchanged, while `data/`, `plots/`, and `mermaid/` were not copied here; resolve them
  against the source commit.
- The placeholder abstract is an empty environment and produces only the "Abstract"
  heading until the rewrite adds text.
