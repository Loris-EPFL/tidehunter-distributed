#!/usr/bin/env python3
"""Scan main.tex body text for numeric measurement claims outside plots.

The check looks for a number followed by a measurement unit or multiplier
(us, µs, ms, s, ops/s, keys/s, GB/s, MB/s, x, ×, %). It ignores:
  * figure and table environments (captions belong to plots/tables),
  * lines annotated with a '% config' comment (configuration sentences),
  * the bibliography region,
  * LaTeX comment-only lines.

Run from the paper directory:

    python3 plots/check_text_numbers.py [main.tex]
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_TEX = ROOT / "main.tex"

# Number followed by a listed unit or multiplier. Keep the unit boundary tight
# so words such as "bytes" or "since" do not match.
PATTERN = re.compile(
    r"(?<![\w.])"
    r"(?P<num>(?:\d+(?:\.\d+)?|\.\d+))"
    r"(?P<sep>\s|~|\\,|\\ |\$\$)?"
    r"(?P<unit>"
    r"\\mu\s*\\mathrm\{s\}|\\us\b|µs\b|us\b|ms\b|ns\b|"
    r"ops/s\b|keys/s\b|calls/s\b|GB/s\b|MB/s\b|MiB/s\b|KiB/s\b|"
    r"x\b|×|\\times\b|%"
    r")"
)

# A bare 's' unit is matched separately to avoid matching LaTeX command text
# or words ending in s; it requires a boundary after the unit.
SECOND_PATTERN = re.compile(
    r"(?<![\w.])(?P<num>\d+(?:\.\d+)?)(?P<sep>\s|~|\\,|\\ )s(?![A-Za-z])"
)


def strip_latex_comments(line: str) -> str:
    return line.split("%", 1)[0]


def main(argv=None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    tex_path = Path(argv[0]) if argv else DEFAULT_TEX
    lines = tex_path.read_text().splitlines()

    in_figure = False
    in_table = False
    in_bib = False
    violations = []
    ignored = {"figure_table": 0, "config": 0, "bibliography": 0, "comment": 0}

    for idx, raw in enumerate(lines, start=1):
        stripped = raw.strip()
        if re.match(r"\\begin\{(figure\*?|table\*?)\}", stripped):
            in_figure = in_figure or stripped.startswith("\\begin{figure")
            in_table = in_table or stripped.startswith("\\begin{table")
            continue
        if re.match(r"\\end\{(figure\*?|table\*?)\}", stripped):
            if stripped.startswith("\\end{figure"):
                in_figure = False
            if stripped.startswith("\\end{table"):
                in_table = False
            continue
        if re.match(r"\\bibliographystyle\{|\\bibliography\{", stripped):
            in_bib = True
            continue

        is_config = raw.rstrip().endswith("% config")
        is_comment = stripped.startswith("%")
        body = raw
        if is_config:
            body = raw[: raw.rfind("% config")]

        matches = list(PATTERN.finditer(strip_latex_comments(body)))
        matches += list(SECOND_PATTERN.finditer(strip_latex_comments(body)))
        if not matches:
            continue

        if in_figure or in_table:
            ignored["figure_table"] += len(matches)
        elif in_bib:
            ignored["bibliography"] += len(matches)
        elif is_config:
            ignored["config"] += len(matches)
        elif is_comment:
            ignored["comment"] += len(matches)
        else:
            for m in matches:
                violations.append((idx, m.group(0), raw.rstrip()))

    print(f"scanned: {tex_path}")
    print(f"violations: {len(violations)}")
    for idx, token, text in violations:
        print(f"  line {idx}: [{token}] {text}")
    print(
        "ignored matches: "
        f"figure/table={ignored['figure_table']}, "
        f"config={ignored['config']}, "
        f"bibliography={ignored['bibliography']}, "
        f"comment={ignored['comment']}"
    )
    return 1 if violations else 0


if __name__ == "__main__":
    raise SystemExit(main())
