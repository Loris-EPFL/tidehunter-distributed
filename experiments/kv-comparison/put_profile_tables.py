#!/usr/bin/env python3
"""Render the decomposition tables from analyzer output directories.

Usage: put_profile_tables.py --analysis <dir> [--analysis <dir> ...] [--out FILE]

Each ``--analysis`` directory holds the ``analysis.json`` written by
``put_profile_analyze.py``. The case name carries the cell: size, callers, arm.
Exactness labels follow the kvstore-concurrency rules.
"""
import argparse
import json
import re
from pathlib import Path

CELL = re.compile(r"CB4PP-put(?P<size>\d+)-c(?P<callers>\d+)-(?P<arm>[a-z0-9]+)"
                  r"(?P<tail>-tail)?-r0-")


def micro(value):
    return "-" if value is None else "%.1f" % (value / 1000.0)


def cells(directory):
    rows = json.loads((Path(directory) / "analysis.json").read_text())
    out = {}
    for row in rows:
        match = CELL.search(row["case"])
        if match is None:
            continue
        key = (int(match["size"]), int(match["callers"]), match["arm"])
        out[key] = row
    return out


def plain_table(rows, sizes):
    lines = ["| size B | callers | rate calls/s | in-flight | api p50 | api p99 | "
             "api p999 | api mean | sched p50 | CPU us/put |",
             "|---|---|---|---|---|---|---|---|---|---|"]
    for key in sorted(rows):
        size, callers, arm = key
        if arm != "plain" or size not in sizes:
            continue
        row = rows[key]
        api = row.get("api") or {}
        lines.append("| %d | %d | %s | %.2f | %s | %s | %s | %s | %s | %s |" % (
            size, callers, ("%.0f" % row["rate"]) if row.get("rate") else "-",
            row.get("inflight_calls") or 0.0,
            micro(api.get("p50_ns")), micro(api.get("p99_ns")),
            micro(api.get("p999_ns")), micro(api.get("mean_ns")),
            micro((row.get("scheduling") or {}).get("p50_ns")),
            ("%.1f" % row["cpu_us_per_call"]) if row.get("cpu_us_per_call") else "-"))
    return lines


def packing_table(rows, sizes):
    lines = ["| size B | callers | frames | batches/frame | frames in flight | "
             "seal members |", "|---|---|---|---|---|---|"]
    for key in sorted(rows):
        size, callers, arm = key
        if arm != "plain" or size not in sizes:
            continue
        window = rows[key].get("window") or {}
        if not window or not window.get("frames"):
            continue
        lines.append("| %d | %d | %s | %.3f | %.3f | %.3f |" % (
            size, callers, window.get("frames"),
            window.get("batches_per_frame", 0), window.get("frames_in_flight", 0),
            window.get("seal_members", 0)))
    return lines


def profile_table(rows, sizes):
    lines = ["| size B | callers | api mean | admission | encode | submit | "
             "frame completion | ack wait | ack own | ack prefix | residual |",
             "|---|---|---|---|---|---|---|---|---|---|---|"]
    for key in sorted(rows):
        size, callers, arm = key
        if not arm.startswith("prof") or size not in sizes:
            continue
        row = rows[key]
        means = row.get("profile") or {}
        api = (row.get("api") or {}).get("mean_ns")
        admission = (means.get("admission") or (None, 0))[0]
        ack = (means.get("ack wait") or (None, 0))[0]
        residual = None
        if None not in (api, admission, ack):
            residual = api - admission - ack
        lines.append("| %d | %d | %s | %s | %s | %s | %s | %s | %s | %s | %s |" % (
            size, callers, micro(api), micro(admission),
            micro((means.get("encode") or (None, 0))[0]),
            micro((means.get("submit") or (None, 0))[0]),
            micro((means.get("frame completion") or (None, 0))[0]),
            micro(ack), micro((means.get("ack own batch") or (None, 0))[0]),
            micro((means.get("ack earlier prefix") or (None, 0))[0]),
            micro(residual)))
    return lines


def timeline_table(rows, sizes):
    order = ["gate wait", "validation+admission", "admit->worker", "group build",
             "encode copy+submit", "CQE wait", "receipt", "publication", "reply+ack"]
    lines = ["| size B | callers | " + " | ".join(order) + " | retained |",
             "|" + "---|" * (len(order) + 3)]
    for key in sorted(rows):
        size, callers, arm = key
        if not arm.startswith("tl") or size not in sizes:
            continue
        row = rows[key]
        timeline = row.get("timeline") or {}
        intervals = timeline.get("intervals") or {}
        lines.append("| %d | %d | %s | %s |" % (
            size, callers,
            " | ".join(micro(intervals.get(label)) for label in order),
            timeline.get("retained")))
    return lines


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--analysis", type=Path, action="append", required=True)
    parser.add_argument("--out", type=Path)
    parser.add_argument("--sizes", default="64,1024")
    args = parser.parse_args()
    sizes = {int(value) for value in args.sizes.split(",")}
    merged = {}
    for directory in args.analysis:
        merged.update(cells(directory))
    blocks = ["## Plain cells", "", *plain_table(merged, sizes), "",
              "## Packing and flight window", "", *packing_table(merged, sizes), "",
              "## Write profile stages (sampled means, nested in the resolve wait)", "",
              *profile_table(merged, sizes), "",
              "## Write timeline intervals (exact, adjacent coordinator events)", "",
              *timeline_table(merged, sizes), ""]
    text = "\n".join(blocks) + "\n"
    if args.out:
        args.out.write_text(text)
    print(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
