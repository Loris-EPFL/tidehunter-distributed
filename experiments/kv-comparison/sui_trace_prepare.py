"""Turn the Sui mainnet sample of `experiments/sui-workload` into the trace that
`kv-research sui-trace` replays.

    python3 sui_trace_prepare.py SAMPLE_DIR OUT.bin.xz [--windows N] [--checkpoints N]

A record is one written value: every object version of the sample (its BCS
bytes) and, per transaction, one record of the size of its transaction, effects
and events, which is never read. The records of a checkpoint are one frame, a
transaction's objects followed by that record. A multi-get is the inputs of one
transaction that an earlier checkpoint of the same window wrote: the others come
from the checkpoint's own writes or their writer is not in the sample.

Beside OUT, `OUT.stats.json` holds what the trace contains and leaves out.
"""
import argparse
import csv
import io
import json
import lzma
import subprocess
import sys
from array import array
from pathlib import Path

MAGIC = b"SUITRC1\n"


def rows(directory, name):
    """The rows of one table of the sample, as dictionaries of its columns."""
    path = Path(directory) / f"{name}.csv"
    if path.is_file():
        with path.open(newline="") as text:
            yield from csv.DictReader(text)
        return
    with subprocess.Popen(["zstdcat", f"{path}.zst"], stdout=subprocess.PIPE) as process:
        yield from csv.DictReader(io.TextIOWrapper(process.stdout, newline=""))
    if process.returncode:
        raise RuntimeError(f"zstdcat failed on {path}.zst")


def build(directory, windows=None, checkpoints=None):
    """`(sizes, frames, multiget_lengths, reads, stats)`; `windows` and
    `checkpoints` keep the first windows and the first checkpoints of each."""
    first = {}
    for row in rows(directory, "windows"):
        first[int(row["window"])] = int(row["first_checkpoint"])

    def kept(row):
        window = int(row["window"])
        return ((windows is None or window < windows)
                and (checkpoints is None or int(row["checkpoint"]) - first[window] < checkpoints))

    # Per transaction, in order: the size of its own record and its objects.
    transactions = {}
    for row in rows(directory, "transactions"):
        if windows is not None and int(row["window"]) >= windows:
            continue
        if checkpoints is not None and int(row["checkpoint"]) - first[int(row["window"])] >= checkpoints:
            continue
        record = sum(int(row[name] or 0)
                     for name in ("transaction_bytes", "effects_bytes", "events_bytes"))
        transactions[(int(row["window"]), int(row["checkpoint"]), int(row["index"]))] = (record, [])
    for row in rows(directory, "output_objects"):
        if not kept(row):
            continue
        place = (int(row["window"]), int(row["checkpoint"]), int(row["transaction_index"]))
        transactions[place][1].append((row["object_id"], row["version"], int(row["bcs_bytes"])))

    sizes, frames = array("I"), array("I")
    records, object_sizes = {}, []
    frame, start = None, 0
    for place in sorted(transactions):
        if frame != place[:2]:
            if len(sizes) > start:
                frames.append(len(sizes) - start)
            frame, start = place[:2], len(sizes)
        own, objects = transactions[place]
        for object_id, version, size in objects:
            if (object_id, version) in records:
                raise ValueError(f"object {object_id} version {version} written twice")
            records[(object_id, version)] = len(sizes)
            sizes.append(size)
            object_sizes.append(size)
        if own:
            sizes.append(own)
    if len(sizes) > start:
        frames.append(len(sizes) - start)

    multigets, unknown, same_checkpoint = {}, 0, 0
    for row in rows(directory, "input_objects"):
        if not kept(row):
            continue
        created = row["version_created_checkpoint"]
        if not created:
            unknown += 1
        elif created == row["checkpoint"]:
            same_checkpoint += 1
        else:
            record = records.get((row["object_id"], row["version"]))
            if record is None:
                raise ValueError(f"no writer for object {row['object_id']} version {row['version']}")
            place = (int(row["window"]), int(row["checkpoint"]), int(row["transaction_index"]))
            multigets.setdefault(place, []).append(record)
    lengths, reads = array("I"), array("I")
    for place in sorted(multigets):
        lengths.append(len(multigets[place]))
        reads.extend(multigets[place])
    if not reads:
        raise ValueError("no read of an earlier checkpoint's write in this part of the sample")

    object_sizes.sort()

    def at(share):
        return object_sizes[min(len(object_sizes) - 1, int(share * len(object_sizes)))]

    stats = {
        "windows": windows or len(first), "checkpoints_per_window": checkpoints,
        "frames": len(frames), "records": len(sizes),
        "record_bytes": sum(sizes),
        "objects": len(object_sizes), "object_bytes": sum(object_sizes),
        "object_size": {"mean": sum(object_sizes) / len(object_sizes), "median": at(0.5),
                        "p90": at(0.9), "p99": at(0.99), "max": object_sizes[-1]},
        "multigets": len(lengths), "multigets_two_or_more": sum(1 for n in lengths if n > 1),
        "reads": len(reads), "read_bytes": sum(sizes[record] for record in reads),
        "left_out": {"inputs_written_before_the_window": unknown,
                     "inputs_written_in_the_same_checkpoint": same_checkpoint},
    }
    return sizes, frames, lengths, reads, stats


def encode(sizes, frames, lengths, reads):
    header = array("I", [len(sizes), len(frames), len(lengths), len(reads)])
    parts = [header, sizes, frames, lengths, reads]
    if sys.byteorder != "little":
        parts = [array("I", part) for part in parts]
        for part in parts:
            part.byteswap()
    return MAGIC + b"".join(part.tobytes() for part in parts)


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("sample")
    parser.add_argument("out")
    parser.add_argument("--windows", type=int)
    parser.add_argument("--checkpoints", type=int)
    args = parser.parse_args()
    sizes, frames, lengths, reads, stats = build(args.sample, args.windows, args.checkpoints)
    with lzma.open(args.out, "wb") as out:
        out.write(encode(sizes, frames, lengths, reads))
    Path(f"{args.out}.stats.json").write_text(json.dumps(stats, indent=2) + "\n")
    print(json.dumps(stats, indent=2))


if __name__ == "__main__":
    main()
