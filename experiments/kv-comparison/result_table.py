#!/usr/bin/env python3
"""One CSV row per store, variant, value size, cell and fleet of the store comparison.

Run on the machine that holds the fleet folders:

    python3 result_table.py --fleets ~/th/fc --out results.csv

The fleets and cases come from result_fleets.json beside this script; only the
"valid" ones are read. A rate is succeeded calls over the measured time, a row
is the median over the rounds (with min and max), latencies are the median over
the rounds of each round's p50, p99 and p99.9 and the largest max of any round
(all from the same histograms), client share is the mean time inside
store calls over measured time times callers, client cores are the client
process's CPU seconds per second (the formulas of cellsum and store_table.py).
A row whose client share is below 95 % is marked client-limited; a cell listed
as not verified carries that mark, and no one may use its rate. A failed cell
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
# The application machine of a case unless its entry names another in "client".
SMALL_CLIENT = "z4m-highmem-16"
# A 30-minute cell also gives the lowest and highest mean rate of its windows.
LONG_CELL, WINDOW_S, LONG_S = "1800s", 300, 1800
# tikv-client 0.4.0 batch_put can report keys it never sent, so no rate of a TiKV
# batched write is published.
NOT_PUBLISHED = "stock client, may drop keys, not published"
DURABILITY = {
    "TideHunter": "page cache",
    "TideHunter single-node": "page cache",
    "Kvrocks": "page cache",
    "Valkey": "process memory, log synced every second",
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
    "p50_us_min", "p50_us_max", "p99_us_min", "p99_us_max",
    "p999_us", "max_us", "write_p999_us", "write_max_us", "p999_us_min", "p999_us_max",
    # Every round in order, separated by ";", for cells whose rounds differ.
    "rounds_calls", "rounds_p50_us", "rounds_p99_us", "rounds_p999_us", "rounds_share",
    # Calls per second of the worst and best 300 s window of a 30-minute cell.
    "window_300s_min", "window_300s_max",
    "client_machine",
)
# Latency statistics of one operation in one round, as round_result stores them.
QUANTILES = ("p50_upper_bound_ns", "p99_upper_bound_ns", "p999_upper_bound_ns", "max_ns")
RESOURCE_COLUMNS = (
    "fleet", "case", "store", "variant", "series", "value_bytes", "servers",
    "server_memory_gib", "coordinator_memory_gib", "memory_total_gib",
    "disk_end_gb", "written_gb", "written_30min_gb", "freed",
)
GIB_PER_MIB = 1 / 1024



def case_archive(fleet: Path, case: str) -> Path:
    """A case's export. A fleet whose controller died was exported from its
    bucket, which puts the archives under results/case-checkpoints."""
    archive = fleet / "checkpoints" / f"{case}.tar.gz"
    return archive if archive.is_file() else fleet / "results" / "case-checkpoints" / f"{case}.tar.gz"

def load_cells(fleet: Path, case: str) -> list:
    """Every cell of one case: the receipt and each export, or partial cells."""
    cells: dict = {}

    def add(cell: dict, where: Path) -> None:
        seen = cells.setdefault(cell["name"], cell)
        if seen.get("succeeded") != cell.get("succeeded"):
            raise SystemExit(f"{where}: two different cells named {cell['name']}")

    archive = case_archive(fleet, case)
    if archive.is_file():
        with tarfile.open(archive) as tf:
            for member in tf.getmembers():
                name = member.name.removeprefix("./")
                # With several application machines the receipt and `result/`
                # hold the merged cells; `client-*/` is one machine of them and
                # `client-pair-check/` a short check before the matrix.
                if any(part.startswith("client-") for part in name.split("/")[:-1]):
                    continue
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
    cores = ticks / cpu["clock_ticks_per_second"] / (exposure / 1e9) if ticks else None
    if "clients" in cell:
        # A merged cell of several application machines: `client_cpu` is one of
        # them, and the cores of all are their sum.
        cores = sum(client["cores"] for client in cell["clients"])
    windows = None
    if LONG_CELL in cell["name"]:
        per_second = cell.get("steady_state", {}).get("per_second_completions")
        if per_second is None:
            per_second = [sum(second) for second in zip(
                *(client["steady_state"]["per_second_completions"]
                  for client in cell["clients"]))]
        if len(per_second) != LONG_S:
            raise SystemExit(f"{cell['name']}: {len(per_second)} seconds, not {LONG_S}")
        windows = [sum(per_second[at:at + WINDOW_S]) / WINDOW_S
                   for at in range(0, LONG_S, WINDOW_S)]
    return {
        "windows": windows,
        "calls": cell["succeeded"] * 1e9 / exposure,
        "latency": {"write" if op.startswith("put") else "read":
                    tuple(d[name] / 1e3 for name in QUANTILES)
                    for op, d in calls.items()},
        "share": sum(d["mean_ns"] * d["count"] for d in calls.values())
                 / (exposure * cell["concurrency"]),
        "cores": cores,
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
        # A round whose p99.9 and max do not count, for example a paused client.
        result["tail"] = name not in spec.get("drop_tail", ())
        found_round = ROUND.search(name)
        result["round"] = int(found_round.group()[2:]) if found_round else 1
        rounds.setdefault(key, []).append(result)

    value_bytes = int(re.match(r"C(\d+)-", case).group(1))
    rows = []
    for key, found in rounds.items():
        parts = CELL.fullmatch(key)
        if parts is None:
            raise SystemExit(f"{fleet}/{case}: unknown cell name {key}")
        batch = int(parts["batch"] or 1)
        rates = [r["calls"] for r in found]
        tails = [r for r in found if r["tail"]]
        latency = {op: (*(median([r["latency"][op][i] for r in found]) for i in range(2)),
                        median([r["latency"][op][2] for r in tails]),
                        max(r["latency"][op][3] for r in tails))
                   for op in found[0]["latency"]}
        # A mixed cell reports reads in p50/p99 and writes beside them.
        main_op = "read" if "read" in latency else "write"
        first = latency[main_op]
        second = latency["write"] if len(latency) == 2 else (None,) * len(QUANTILES)
        p50s, p99s = ([r["latency"][main_op][i] for r in found] for i in range(2))
        p999s = [r["latency"][main_op][2] for r in tails]
        share = median([r["share"] for r in found])
        errors = sum(r["errors"] for r in found)
        marks = list(spec["marks"])
        unverified = spec.get("not_verified", {})
        if key in unverified.get("cells", ()):
            marks.append(f"not verified: {unverified['why']}")
        if spec["store"] == "TiKV" and parts["op"] == "write" and batch > 1:
            marks.append(NOT_PUBLISHED)
        provisional = spec.get("provisional", {})
        if key in provisional.get("cells", ()):
            marks.append(f"provisional: {provisional['why']}")
        if share < CLIENT_LIMITED_BELOW:
            marks.append("client-limited")
        if errors:
            marks.append(f"{errors} errors")
        if len(found) == 1:
            marks.append("1 round")
        series, suffix, cell = spec["series"], parts["suffix"] or "", key
        variant = spec.get("variant", "")
        if suffix == "fq":
            # The reads repeated with `fq` on the servers are a row of their own.
            series, suffix, cell = series + "-fq", "", key.removesuffix("-fq")
            variant = "single root fq on the owners"
        rows.append({
            "store": spec["store"], "transport": spec["transport"],
            "value_bytes": value_bytes, "cell": cell,
            "calls_per_s": round(median(rates), 1),
            "values_per_s": round(median(rates) * batch, 1),
            "p50_us": round(first[0], 1), "p99_us": round(first[1], 1),
            "rounds": len(found), "client_share": round(share, 4),
            "marks": "; ".join(marks), "fleet": fleet.removeprefix("out-"),
            "variant": variant,
            "durability": DURABILITY[spec["store"]],
            "op": parts["op"], "callers": int(parts["callers"]), "batch": batch,
            "grouped": int(parts["kind"] == "g"), "suffix": suffix,
            "calls_per_s_min": round(min(rates), 1),
            "calls_per_s_max": round(max(rates), 1),
            "write_p50_us": None if second[0] is None else round(second[0], 1),
            "write_p99_us": None if second[1] is None else round(second[1], 1),
            "errors": errors,
            "client_cores": None if (c := median([r["cores"] for r in found])) is None
                            else round(c, 2),
            "series": series, "use": " ".join(spec["use"]),
            "p50_us_min": round(min(p50s), 1), "p50_us_max": round(max(p50s), 1),
            "p99_us_min": round(min(p99s), 1), "p99_us_max": round(max(p99s), 1),
            "p999_us": round(first[2], 1), "max_us": round(first[3], 1),
            "write_p999_us": None if second[2] is None else round(second[2], 1),
            "write_max_us": None if second[3] is None else round(second[3], 1),
            "p999_us_min": round(min(p999s), 1), "p999_us_max": round(max(p999s), 1),
            **{column: ";".join(str(round(value(r), 1))
                                for r in sorted(found, key=lambda r: r["round"]))
               for column, value in (
                   ("rounds_calls", lambda r: r["calls"]),
                   ("rounds_p50_us", lambda r: r["latency"][main_op][0]),
                   ("rounds_p99_us", lambda r: r["latency"][main_op][1]),
                   ("rounds_p999_us", lambda r: r["latency"][main_op][2]))},
            "rounds_share": ";".join(str(round(r["share"], 4))
                                     for r in sorted(found, key=lambda r: r["round"])),
            **({"window_300s_min": round(min(w for r in found for w in r["windows"]), 1),
                "window_300s_max": round(max(w for r in found for w in r["windows"]), 1)}
               if all(r["windows"] for r in found) else {}),
            "client_machine": spec.get("client", SMALL_CLIENT),
        })
    return rows


def written_bytes(cells: list, value_bytes: int) -> float:
    """Logical bytes the cells wrote: put calls, times the batch for batches."""
    total = 0
    for cell in cells:
        for name, found in cell.get("distributions", {}).items():
            if name == "put.api.success":
                total += found["count"]
            elif name == "put_batch.api.success":
                batch = CELL.fullmatch(ROUND.sub("", cell["name"]))
                total += found["count"] * int(batch["batch"])
    return total * value_bytes


def resource_row(fleet: str, case: str, spec: dict, fleet_dir: Path, cells: list) -> dict | None:
    """Memory limits and disk use of a case from its receipt; None without one."""
    archive = case_archive(fleet_dir, case)
    if not archive.is_file():
        return None
    with tarfile.open(archive) as tf:
        member = next((m for m in tf.getmembers()
                       if m.name.removeprefix("./") == "receipt.json"), None)
        if member is None:
            return None
        receipt = json.load(tf.extractfile(member))
    job = receipt["job"]
    single = job["backend"] == "native"
    server = job["server_memory_mib"] * GIB_PER_MIB
    servers = 1 if single else len({entry[0] for found in receipt["memory"].values()
                                    for entry in found
                                    if entry[1] == job["server_memory_mib"]})
    # Only distributed TideHunter keeps part of the store (its index) on the client.
    coordinator = (job["coordinator_memory_mib"] * GIB_PER_MIB
                   if job["backend"].startswith("tidehunter") else 0)
    value_bytes = int(re.match(r"C(\d+)-", case).group(1))
    disk = receipt.get("disk_use") or []
    long_cells = [c for c in cells if ROUND.sub("", c["name"]) == "write-c64-1800s"
                  and round_result(c)]
    return {
        "fleet": fleet.removeprefix("out-"), "case": case, "store": spec["store"],
        "variant": spec.get("variant", ""), "series": spec["series"],
        "value_bytes": value_bytes, "servers": servers,
        "server_memory_gib": round(server, 1),
        "coordinator_memory_gib": round(coordinator, 1),
        "memory_total_gib": round(server * servers + coordinator, 1),
        # The sampler starts during the fill and records no wall clock, so only
        # the last sample (during the last write cells) has a known meaning.
        "disk_end_gb": round(sum(disk[-1]["data_bytes"]) / 1e9) if disk else None,
        "written_gb": round(written_bytes(cells, value_bytes) / 1e9),
        "written_30min_gb": round(written_bytes(long_cells, value_bytes) / 1e9)
                            if long_cells else None,
        "freed": spec.get("freed", ""),
    }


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
    parser.add_argument("--resources", type=Path,
                        help="also write memory limits and disk use per case")
    args = parser.parse_args()
    listed = json.loads(args.list.read_text())

    rows, resources = [], []
    for fleet, entry in listed["valid"].items():
        for case, spec in entry["cases"].items():
            cells = load_cells(args.fleets / fleet, case)
            rows += case_rows(fleet, case, spec, cells)
            found = resource_row(fleet, case, spec, args.fleets / fleet, cells)
            if found:
                resources.append(found)
    report_unlisted(args.fleets, listed)
    rows.sort(key=lambda r: (r["value_bytes"], r["store"], r["variant"], r["transport"],
                             r["op"], r["grouped"], r["batch"], r["callers"],
                             r["suffix"], r["fleet"]))
    with args.out.open("w", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    print(f"wrote {len(rows)} rows to {args.out}", file=sys.stderr)
    if args.resources:
        with args.resources.open("w", newline="") as out:
            writer = csv.DictWriter(out, fieldnames=RESOURCE_COLUMNS)
            writer.writeheader()
            writer.writerows(resources)
        print(f"wrote {len(resources)} cases to {args.resources}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
