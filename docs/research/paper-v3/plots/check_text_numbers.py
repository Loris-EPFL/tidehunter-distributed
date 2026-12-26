#!/usr/bin/env python3
"""Scan main.tex body text for numeric measurement claims outside plots.

The check looks for a number followed by a measurement unit or multiplier
(us, µs, ms, s, ops/s, keys/s, GB/s, MB/s, x, ×, %), a magnitude/fold/percent
phrase (million, billion, thousand, fold, percent), or a comparative rate word
(twice, half, doubles). It ignores:
  * figure and table environments (captions belong to plots/tables),
  * lines annotated with a '% config' comment inside the Experimental Setup subsection,
  * the bibliography region,
  * LaTeX comment-only lines,
  * visible TODO blocks written with \\todo{...}.

Every exempted config line is printed verbatim, and a '% config' marker outside
the Experimental Setup subsection is reported as a violation.

A sentence that gives the 99th percentile of a write cell whose 99.9th is more
than TAIL_RATIO times higher must give the 99.9th too (data/write-tails.json,
written by make_numbers.py). A write p99 without a known p99.9 is refused.

Run from the paper directory:

    python3 plots/check_text_numbers.py [main.tex]
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_TEX = ROOT / "main.tex"
TAILS = ROOT / "data" / "write-tails.json"
TAIL_RATIO = 20
WRITE_P99 = re.compile(r"\\val\{([^}]*\bwrite[\w-]*)\.p99(?:ms)?\}")
# Sentence ends: punctuation before a capital or a command, or a blank line.
SENTENCE_END = re.compile(r"(?<=[.!?])\s+(?=[A-Z\\])|\n\s*\n")

# Number followed by a listed unit, multiplier, magnitude, fold, or percent
# token. Keep the unit boundary tight so words such as "bytes" do not match.
PATTERN = re.compile(
    r"(?<![\w.])"
    r"(?P<num>(?:\d+(?:\.\d+)?|\.\d+))"
    r"(?P<sep>\s|~|\\,|\\ |\$\$|-)?"
    r"(?P<unit>"
    r"\\mu\s*\\mathrm\{s\}|\\us\b|µs\b|us\b|ms\b|ns\b|"
    r"ops/s\b|keys/s\b|calls/s\b|GB/s\b|MB/s\b|MiB/s\b|KiB/s\b|"
    r"x\b|×|\\times\b|\\?%|"
    r"percent\b|million\b|billion\b|thousand\b|fold\b"
    r")"
)

# A bare 's' unit is matched separately to avoid matching LaTeX command text
# or words ending in s; it requires a boundary after the unit.
SECOND_PATTERN = re.compile(
    r"(?<![\w.])(?P<num>\d+(?:\.\d+)?)(?P<sep>\s|~|\\,|\\ )s(?![A-Za-z])"
)

# Comparative rate words that carry a quantitative claim without a numeral.
WORD_PATTERN = re.compile(r"\b(?:twice|half|doubles?|doubled|halves)\b", re.IGNORECASE)


def strip_latex_comments(line: str) -> str:
    return line.split("%", 1)[0]


def strip_todo_segments(line: str, depth: int):
    """Remove balanced \\todo{...} content so TODO text is not scanned."""
    out = []
    i = 0
    n = len(line)
    while i < n:
        if depth == 0:
            if line.startswith("\\todo", i):
                j = i + 5
                while j < n and line[j].isspace():
                    j += 1
                if j < n and line[j] == "{":
                    depth = 1
                    i = j + 1
                    continue
            out.append(line[i])
            i += 1
        else:
            ch = line[i]
            if ch == "{":
                depth += 1
            elif ch == "}":
                depth -= 1
            i += 1
    return "".join(out), depth


def tail_violations(lines: list, tails: dict) -> list:
    """(line, key, sentence) of every write p99 that hides its 99.9th."""
    body = "\n".join(strip_latex_comments(line) for line in lines)
    body = re.sub(r"\\begin\{(figure\*?|table\*?)\}.*?\\end\{\1\}",
                  lambda m: "\n" * m.group(0).count("\n"), body, flags=re.S)
    found, start = [], 0
    for end in [m.start() for m in SENTENCE_END.finditer(body)] + [len(body)]:
        sentence = body[start:end]
        for match in WRITE_P99.finditer(sentence):
            key = match.group(1)
            line = body.count("\n", 0, start + match.start()) + 1
            if key not in tails:
                found.append((line, f"no p99.9 known for {key}", sentence.strip()))
                continue
            values = tails[key]
            if values is None:
                continue
            p99, p999 = values
            named = re.search(rf"\\val\{{{re.escape(key)}\.p999(?:ms)?\}}", sentence)
            if (p999 is None or p999 > TAIL_RATIO * p99) and not named:
                found.append((line, f"write p99 of {key} without its p99.9", sentence.strip()))
        start = end
    return found


def main(argv=None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    tex_path = Path(argv[0]) if argv else DEFAULT_TEX
    lines = tex_path.read_text().splitlines()

    in_figure = False
    in_table = False
    in_bib = False
    current_subsection = None
    todo_depth = 0
    violations = []
    ignored = {"figure_table": 0, "config": 0, "bibliography": 0, "comment": 0}
    exempted_config = []

    for idx, raw in enumerate(lines, start=1):
        stripped = raw.strip()
        clean_line, todo_depth = strip_todo_segments(raw, todo_depth)
        m = re.match(r"\\subsection\{([^}]*)\}", stripped)
        if m:
            current_subsection = m.group(1)
        elif re.match(r"\\section\{", stripped):
            current_subsection = None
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
        body = clean_line
        if is_config:
            body = raw[: raw.rfind("% config")]
            exempted_config.append((idx, raw.rstrip()))
            if current_subsection != "Experimental Setup":
                violations.append(
                    (
                        idx,
                        "config marker outside Setup",
                        f"subsection={current_subsection!r}: {raw.rstrip()}",
                    )
                )

        matches = list(PATTERN.finditer(strip_latex_comments(body)))
        matches += list(SECOND_PATTERN.finditer(strip_latex_comments(body)))
        matches += list(WORD_PATTERN.finditer(strip_latex_comments(body)))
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
            for match in matches:
                violations.append((idx, match.group(0), raw.rstrip()))

    violations += tail_violations(lines, json.loads(TAILS.read_text()))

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
    print(f"exempted config lines: {len(exempted_config)}")
    for idx, text in exempted_config:
        print(f"  line {idx}: {text}")
    return 1 if violations else 0


if __name__ == "__main__":
    raise SystemExit(main())
