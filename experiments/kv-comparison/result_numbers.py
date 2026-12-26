#!/usr/bin/env python3
"""Fill the numbers of the planned paper passages from the result CSVs and
preview them.

    python3 result_numbers.py --csv results.csv --proposal PAPER-CHANGES-PLANNED.md \\
        --figures draft/ --out preview/

Reads the ```latex blocks under the heading "## 4 KiB evaluation" of the
proposal, resolves every \\val{c4.*} in them, writes numbers-4k.tex and builds
preview.pdf with the four 4 KiB figures. A number without a row is printed as a
red gap. The claims the passages make are checked against the rows; a failed
claim is printed.

Keys: c4.<store>.<cell>.<kops|mvps|p50|p99>, c4.ratio.g16 and settings.
"""

from __future__ import annotations

import argparse
import csv
import re
import shutil
import subprocess
import sys
from pathlib import Path

from result_figures import Data

STORES = {"th": "th-rdma", "tcp": "th-tcp", "single": "th-single", "kv": "kvrocks",
          "kvb": "kvrocks-blob", "tikv": "tikv", "aero": "aerospike", "garnet": "garnet",
          "valkey": "valkey"}
# Disk-based stores other than TideHunter: Valkey and single-node TideHunter are references.
RIVALS = ("kv", "kvb", "tikv", "aero", "garnet")
# Settings the passages name, with their source.
SETTINGS = {
    "c4.keys": "87.9",          # million keys (FAIRNESS-AUDIT-2026-12-25.md, section 1)
    "c4.gb": "360",             # data set (same)
    "c4.mem.fleet": "120",      # GiB over the fleet (same)
    "c4.mem.single": "114",     # GiB (section 2, single node)
    "c4.cellkeys": "700",       # 87.9M keys over 131,072 cells = 671
    "c4.snapshot.gib": "8",     # store_trial.py ENGINE snapshot_written_bytes
    "c4.limited.pct": "95",     # client-limited rule
    "c4.equal.pct": "10",       # the paper's rule for equal rates
}
GAP = r"\textcolor{red}{[gap]}"
PAPER_FIGURES = {"eval-4k-reads": "fig-reads-callers", "eval-4k-writes": "fig-writes-callers",
                 "eval-4k-batches": "fig-batches-grouped", "eval-4k-single": "fig-single-4k"}


class Numbers:
    def __init__(self, data: Data, resources: list):
        self.data = data
        self.resources = resources

    def row(self, store: str, cell: str) -> dict | None:
        series = STORES[store]
        batched = re.search(r"-[bg]\d+", cell)
        # Random and grouped batches come from the same run, so they compare.
        if store == "th" and batched:
            series = self.data.grouped_tidehunter()
        use = "grouped" if batched and store != "single" else None
        return self.data.get(series, cell, 4096, use)

    def value(self, store: str, cell: str, metric: str) -> float | None:
        row = self.row(store, cell)
        if row is None:
            return None
        if metric == "kops":
            return float(row["calls_per_s"]) / 1e3
        if metric == "mvps":
            return float(row["values_per_s"]) / 1e6
        if metric in ("p50", "p99"):
            return float(row[f"{metric}_us"])
        raise SystemExit(f"unknown metric {metric}")

    def ratio_g16(self) -> float | None:
        own = self.value("th", "read-c16-g16", "mvps")
        rivals = [v for s in RIVALS
                  if (v := self.value(s, "read-c16-g16", "mvps")) is not None]
        return None if own is None or not rivals else own / max(rivals)

    def text(self, key: str) -> str:
        if key in SETTINGS:
            return SETTINGS[key]
        if key == "c4.ratio.g16":
            found = self.ratio_g16()
            return GAP if found is None else f"{found:.1f}"
        if key == "c4.garnet.disk.tb":
            ends = [float(r["disk_end_gb"]) for r in self.resources
                    if r["series"] == "garnet" and r["disk_end_gb"]]
            return GAP if not ends else f"{ends[-1] / 1000:.0f}"
        parts = key.split(".")
        if len(parts) != 4 or parts[0] != "c4" or parts[1] not in STORES:
            raise SystemExit(f"unknown key {key}")
        _, store, cell, metric = parts
        found = self.value(store, cell, metric)
        if found is None:
            return GAP
        if metric == "mvps":
            return f"{found:.2f}"
        return f"{found:.0f}"

    def claims(self) -> list:
        """(sentence, holds) for every comparison the passages state."""
        def pair(a, b, cell, metric):
            x, y = self.value(a, cell, metric), self.value(b, cell, metric)
            return None if x is None or y is None else (x, y)

        def check(sentence, values, test):
            return sentence, None if values is None else test(*values)

        equal = float(SETTINGS["c4.equal.pct"]) / 100
        found = [
            check("TideHunter and Aerospike read single values equally fast (c64)",
                  pair("th", "aero", "read-c64", "kops"),
                  lambda x, y: abs(x - y) <= equal * max(x, y)),
        ]
        for s in RIVALS:
            found.append(check(f"TideHunter reads groups of 16 faster than {s}",
                               pair("th", s, "read-c16-g16", "mvps"), lambda x, y: x > y))
            found.append(check(f"no disk store ({s}) reads single values much faster (c64)",
                               pair("th", s, "read-c64", "kops"),
                               lambda x, y: y <= x / (1 - equal)))
        for s in ("aero", "garnet"):
            found.append(check(f"{s} writes faster than TideHunter (c64)",
                               pair(s, "th", "write-c64", "kops"), lambda x, y: x > y))
        found.append(check("single-node reads faster than distributed (c64)",
                           pair("single", "th", "read-c64", "kops"), lambda x, y: x > y))
        return found


def latex_blocks(proposal: Path) -> list:
    text = proposal.read_text()
    start = text.index("## 4 KiB evaluation")
    end = text.find("\n## ", start + 1)
    section = text[start:] if end < 0 else text[start:end]
    return re.findall(r"```latex\n(.*?)```", section, re.S)


PREAMBLE = r"""\documentclass[letterpaper,twocolumn,10pt]{article}
\usepackage[margin=1.8cm]{geometry}
\usepackage{graphicx,amsmath,xcolor,hyperref}
\newcommand{\us}{\ensuremath{\mu\mathrm{s}}}
\newcommand{\caveat}[1]{\ \textcolor{red}{[Caveat: #1]}}
\newcommand{\val}[1]{\ifcsname val@#1\endcsname\csname val@#1\endcsname
\else\errmessage{undefined value #1}\fi}
\input{numbers-4k}
\begin{document}
"""


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--csv", type=Path, required=True)
    parser.add_argument("--proposal", type=Path, required=True)
    parser.add_argument("--figures", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    with args.csv.with_name("resources.csv").open() as f:
        numbers = Numbers(Data(args.csv), list(csv.DictReader(f)))
    blocks = latex_blocks(args.proposal)
    keys = sorted({k for block in blocks for k in re.findall(r"\\val\{(c4\.[^}]*)\}", block)})
    (args.out / "figures").mkdir(parents=True, exist_ok=True)
    values = {key: numbers.text(key) for key in keys}
    (args.out / "numbers-4k.tex").write_text("".join(
        rf"\expandafter\def\csname val@{key}\endcsname{{{value}}}" + "\n"
        for key, value in values.items()))
    for paper_name, draft_name in PAPER_FIGURES.items():
        shutil.copyfile(args.figures / f"{draft_name}.pdf",
                        args.out / "figures" / f"{paper_name}.pdf")
    (args.out / "preview.tex").write_text(
        PREAMBLE + "\n\\bigskip\n".join(blocks) + "\n\\end{document}\n")
    subprocess.run(["latexmk", "-pdf", "-cd", "-interaction=nonstopmode", "-halt-on-error",
                    str(args.out / "preview.tex")], check=True, capture_output=True)

    gaps = [k for k, v in values.items() if v == GAP]
    print(f"{len(values)} keys, {len(gaps)} gaps: {', '.join(gaps) or 'none'}")
    for sentence, holds in numbers.claims():
        if holds is not True:
            print(f"claim {'UNKNOWN (gap)' if holds is None else 'FAILS'}: {sentence}")
    print(f"wrote {args.out / 'preview.pdf'}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
