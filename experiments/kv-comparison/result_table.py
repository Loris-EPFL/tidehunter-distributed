#!/usr/bin/env python3
"""One CSV row per store, variant, value size, cell and fleet of the store comparison.

Run on the machine that holds the fleet folders:

    python3 result_table.py --fleets ~/th/fc --out results.csv

The fleets and cases come from result_fleets.json beside this script; only the
"valid" ones are read. A rate is succeeded calls over the measured time, a row
is the median over the rounds (with min and max), latencies are the median over
the rounds of each round's p50 and p99, client share is the mean time inside
store calls over measured time times callers, client cores are the client
process's CPU seconds per second (the formulas of cellsum and store_table.py).
A row whose client share is below 95 % is marked client-limited. A failed cell
gives no row and is reported; a cell that was never measured gives no row.
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import statistics
import sys
import tarfile
from pathlib import Path

# A round suffix sits at the end of a name or before a variant ("-r1-reclaim100").
ROUND = re.compile(r"-r\d+(?=$|-)")
# Sweeps over one setting (threads, workers, processes) that pick a value.
SWEEP = re.compile(r"-(?:w|t|p)\d+$")
CELL = re.compile(r"(?P<op>read|write|mixed)-c(?P<callers>\d+)"
                  r"(?:-(?P<kind>[bg])(?P<batch>\d+))?(?:-(?P<suffix>.+))?")
CLIENT_LIMITED_BELOW = 0.95
DURABILITY = {
    "TideHunter": "page cache",
    "TideHunter single-node": "page cache",
    "Kvrocks": "page cache",
    "Valkey": "synced every second",
    "TiKV": "synced log",
    "Aerospike": "process memory",
    "Garnet": "process memory",
}
# The first columns are the ones asked for; the rest serve the figures.
COLUMNS = (
    "store", "transport", "value_bytes", "cell", "calls_per_s", "values_per_s",
    "p50_us", "p99_us", "rounds", "client_share", "marks", "fleet",
    "variant", "durability", "op", "callers", "batch", "grouped", "suffix",
    "calls_per_s_min", "calls_per_s_max", "write_p50_us", "write_p99_us",
    "errors", "client_cores", "series", "use",
)


def load_cells(fleet: Path, case: str) -> list:
    """Every cell of one case: the receipt and each export, or partial cells."""
    cells: dict = {}

    def add(cell: dict, where: Path) -> None:
        seen = cells.setdefault(cell["name"], cell)
        if seen.get("succeeded") != cell.get("succeeded"):
            raise SystemExit(f"{where}: two different cells named {cell['name']}")

    archive = fleet / "checkpoints" / f"{case}.tar.gz"
    if archive.is_file():
        with tarfile.open(archive) as tf:
            for member in tf.getmembers():
                name = member.name.removeprefix("./")
                if name == "receipt.json":
                    found = json.load(tf.extractfile(member)).get("cells", [])
                elif name.endswith("/cells.json"):
                    found = json.load(tf.extractfile(member))
                else:
                    continue
                for cell in found:
                    add(cell, archive)
    else:
        for path in sorted((fleet / "results" / "partial-cells" / case).glob("*.json")):
            add(json.loads(path.read_text())["cell"], path)
    if not cells:
        raise SystemExit(f"{fleet.name}/{case}: listed as valid, but no cells")
    return list(cells.values())


def round_result(cell: dict) -> dict | None:
    """Rate, latencies, client share and cores of one round; None if it failed."""
    if cell.get("error") or not cell.get("exposure_ns"):
        return None
    exposure = cell["exposure_ns"]
    calls = {name.split(".")[0]: d for name, d in cell["distributions"].items()
             if name.endswith(".api.success") and d["count"]}
    cpu = cell.get("client_cpu") or {}
    ticks = (cpu.get("process") or {}).get("cpu_ticks")
    return {
        "calls": cell["succeeded"] * 1e9 / exposure,
        "latency": {"write" if op.startswith("put") else "read":
                    (d["p50_upper_bound_ns"] / 1e3, d["p99_upper_bound_ns"] / 1e3)
                    for op, d in calls.items()},
        "share": sum(d["mean_ns"] * d["count"] for d in calls.values())
                 / (exposure * cell["concurrency"]),
        "cores": ticks / cpu["clock_ticks_per_second"] / (exposure / 1e9) if ticks else None,
        "errors": (cell.get("errors_or_wrong_values") or 0)
                  + (cell.get("timeouts_or_unknown_mutations") or 0),
    }


def median(values: list) -> float | None:
    values = [v for v in values if v is not None]
    return statistics.median(values) if values else None


def case_rows(fleet: str, case: str, spec: dict, cells: list) -> list:
    rounds: dict = {}
    for cell in cells:
        name = cell["name"]
        if (name.endswith("not-measured") or SWEEP.search(name)
                or name in spec.get("drop", ())):
            continue
        key = ROUND.sub("", name)
        if "only" in spec and key not in spec["only"]:
            continue
        result = round_result(cell)
        if result is None:
            print(f"failed cell left out: {fleet}/{case} {name}: {cell.get('error')}",
                  file=sys.stderr)
            continue
        rounds.setdefault(key, []).append(result)

    value_bytes = int(re.match(r"C(\d+)-", case).group(1))
    rows = []
    for key, found in rounds.items():
        parts = CELL.fullmatch(key)
        if parts is None:
            raise SystemExit(f"{fleet}/{case}: unknown cell name {key}")
        batch = int(parts["batch"] or 1)
        rates = [r["calls"] for r in found]
        latency = {op: (median([r["latency"][op][0] for r in found]),
                        median([r["latency"][op][1] for r in found]))
                   for op in found[0]["latency"]}
        # A mixed cell reports reads in p50/p99 and writes beside them.
        first = latency.get("read") or latency["write"]
        second = latency["write"] if len(latency) == 2 else (None, None)
        share = median([r["share"] for r in found])
        errors = sum(r["errors"] for r in found)
        marks = list(spec["marks"])
        if share < CLIENT_LIMITED_BELOW:
            marks.append("client-limited")
        if errors:
            marks.append(f"{errors} errors")
        if len(found) == 1:
            marks.append("1 round")
        rows.append({
            "store": spec["store"], "transport": spec["transport"],
            "value_bytes": value_bytes, "cell": key,
            "calls_per_s": round(median(rates), 1),
            "values_per_s": round(median(rates) * batch, 1),
            "p50_us": round(first[0], 1), "p99_us": round(first[1], 1),
            "rounds": len(found), "client_share": round(share, 4),
            "marks": "; ".join(marks), "fleet": fleet.removeprefix("out-"),
            "variant": spec.get("variant", ""),
            "durability": DURABILITY[spec["store"]],
            "op": parts["op"], "callers": int(parts["callers"]), "batch": batch,
            "grouped": int(parts["kind"] == "g"), "suffix": parts["suffix"] or "",
            "calls_per_s_min": round(min(rates), 1),
            "calls_per_s_max": round(max(rates), 1),
            "write_p50_us": None if second[0] is None else round(second[0], 1),
            "write_p99_us": None if second[1] is None else round(second[1], 1),
            "errors": errors,
            "client_cores": None if (c := median([r["cores"] for r in found])) is None
                            else round(c, 2),
            "series": spec["series"], "use": " ".join(spec["use"]),
        })
    return rows


def report_unlisted(fleets: Path, listed: dict) -> None:
    """Name pending fleets and fleets with data that the list does not mention."""
    for name, why in listed["pending"].items():
        print(f"pending: {name}: {why}", file=sys.stderr)
    known = {name for state in ("valid", "invalid", "pending", "excluded")
             for name in listed[state]}
    for folder in sorted(fleets.glob("out-m*")):
        if folder.name not in known and any((folder / "checkpoints").glob("*.tar.gz")):
            print(f"NOT LISTED, not read: {folder.name}", file=sys.stderr)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--fleets", type=Path, required=True)
    parser.add_argument("--list", type=Path,
                        default=Path(__file__).with_name("result_fleets.json"))
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    listed = json.loads(args.list.read_text())

    rows = []
    for fleet, entry in listed["valid"].items():
        for case, spec in entry["cases"].items():
            cells = load_cells(args.fleets / fleet, case)
            rows += case_rows(fleet, case, spec, cells)
    report_unlisted(args.fleets, listed)
    rows.sort(key=lambda r: (r["value_bytes"], r["store"], r["variant"], r["transport"],
                             r["op"], r["grouped"], r["batch"], r["callers"],
                             r["suffix"], r["fleet"]))
    with args.out.open("w", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    print(f"wrote {len(rows)} rows to {args.out}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
