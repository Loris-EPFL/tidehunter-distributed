#!/usr/bin/env python3
"""Rebuild one completed window's results from its per-cell bucket checkpoints.

The controller uploads one checkpoint archive and one manifest per finished case
under `<prefix>/results/case-checkpoints/`. A window whose controller export
never landed is rebuilt from those objects alone: every archive is verified
against its manifest, every member against its recorded size and sha256, the
case's report row is computed once and bound into the case receipt, and the
attempt root that `merge-attempts` and the report consume is written. Large raw
payloads stay in the bucket, reachable through the archive key recorded for
each case. The tool never contacts the fleet and never writes to the bucket.

Usage:
  salvage_window.py --output DIR --bucket B --prefix P [--impersonate SA] [...]
  salvage_window.py --output DIR --staged DIR [...]
  [--expected cases.json] [--matrix matrix.json] [--payload-limit-bytes N]
"""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile

import cloud_campaign

CHECKPOINT = "results/case-checkpoints/"
# Files above this size already live in the uploaded checkpoint; the attempt
# root lists them instead of copying them again. The receipt and the bound
# report row are the interface every consumer reads, so they are always kept.
PAYLOAD_LIMIT_BYTES = 4 * 1024 * 1024
INTERFACE_FILES = frozenset({"receipt.json", cloud_campaign.CASE_SUMMARY_FILE})


class SalvageError(RuntimeError):
    """The salvaged evidence differs from the uploaded checkpoint identity."""


def digest(path):
    hasher = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for chunk in iter(lambda: stream.read(1 << 20), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


def copy_verified(source, target, record):
    """Copy one admitted file and confirm the copied bytes."""
    target.parent.mkdir(parents=True, exist_ok=True)
    hasher, size = hashlib.sha256(), 0
    with Path(source).open("rb") as input_, target.open("xb") as output:
        for chunk in iter(lambda: input_.read(1 << 20), b""):
            hasher.update(chunk)
            size += len(chunk)
            output.write(chunk)
    if size != record["bytes"] or hasher.hexdigest() != record["sha256"]:
        raise SalvageError("salvaged file differs from its manifest record: " + str(target))


def extract(archive, directory, records):
    """Write one checkpointed case tree, verifying every archived member."""
    written = {}
    with tarfile.open(archive, "r|gz") as bundle:
        for member in bundle:
            if not member.isfile():
                raise SalvageError("checkpoint holds a nonregular member: " + member.name)
            name = Path(member.name)
            if name.is_absolute() or ".." in name.parts:
                raise SalvageError("checkpoint member escapes the case directory: " + member.name)
            relative = str(name)
            record = records.get(relative)
            if record is None:
                raise SalvageError("checkpoint member lacks a manifest record: " + relative)
            target = Path(directory) / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            hasher, size = hashlib.sha256(), 0
            source = bundle.extractfile(member)
            with target.open("xb") as output:
                for chunk in iter(lambda: source.read(1 << 20), b""):
                    hasher.update(chunk)
                    size += len(chunk)
                    output.write(chunk)
            if size != record["bytes"] or hasher.hexdigest() != record["sha256"]:
                raise SalvageError("checkpoint member differs from its manifest record: " + relative)
            written[relative] = record
    missing = set(records) - set(written)
    if missing:
        raise SalvageError("checkpoint lacks manifest records: " + ", ".join(sorted(missing)))
    return written


def salvage(planned, *, output, fetch, matrix=None, expected=None,
            payload_limit=PAYLOAD_LIMIT_BYTES, scratch=None):
    """Rebuild one window's attempt root from its per-cell checkpoints.

    `planned` is the ordered case list of the window matrix; `fetch(case,
    directory)` provides `<case>.json` and `<case>.tar.gz` and returns the two
    paths. One case tree is extracted at a time, so the peak disk use is the
    largest cell, not the window.
    """
    output = Path(output)
    if output.exists():
        raise ValueError("salvage output must not exist")
    expected = set(planned if expected is None else expected)
    outside = expected - set(planned)
    if outside:
        raise ValueError("salvage expects cases outside the window matrix: "
                         + ", ".join(sorted(outside)))
    (output / "cases").mkdir(parents=True)
    entries, rows = [], []
    for case in planned:
        # One case tree at a time: a window's raw payloads are far larger than
        # the scratch disk, and only small files leave this block.
        with tempfile.TemporaryDirectory(prefix="salvage-", dir=scratch) as temporary:
            work = Path(temporary)
            manifest_path, archive_path = fetch(case, work)
            manifest = json.loads(Path(manifest_path).read_text())
            if manifest.get("case_id") != case:
                raise SalvageError("checkpoint manifest names another case: " + case)
            archive = manifest.get("archive") or {}
            if (archive.get("bytes") != Path(archive_path).stat().st_size
                    or digest(archive_path) != archive.get("sha256")):
                raise SalvageError("checkpoint archive differs from its manifest: " + case)
            directory = work / case
            directory.mkdir()
            written = extract(archive_path, directory, manifest["files"])
            receipt = json.loads((directory / "receipt.json").read_text())
            if receipt.get("status") != manifest.get("status"):
                raise SalvageError("checkpoint receipt status differs from its manifest: " + case)
            row = cloud_campaign.persist_case_summary(directory)
            for name in ("receipt.json", cloud_campaign.CASE_SUMMARY_FILE):
                written[name] = {"bytes": (directory / name).stat().st_size,
                                 "sha256": digest(directory / name)}
            payload = []
            for relative, record in sorted(written.items()):
                if record["bytes"] > payload_limit and relative not in INTERFACE_FILES:
                    payload.append({"path": relative, "bytes": record["bytes"],
                                    "sha256": record["sha256"], "archive": archive["key"]})
                    continue
                copy_verified(directory / relative, output / "cases" / case / relative, record)
            entries.append({"case_id": case, "status": receipt["status"],
                            "report_status": row["status"],
                            "manifest_key": CHECKPOINT + case + ".json",
                            "archive_key": archive["key"], "archive_bytes": archive["bytes"],
                            "archive_sha256": archive["sha256"], "files": len(written),
                            "bytes": sum(record["bytes"] for record in written.values()),
                            "payload": payload, "observed_utc": manifest.get("observed_utc")})
            rows.append(row)
    if matrix is not None:
        (output / "matrix.json").write_text(matrix)
    cloud_campaign.write_csv_report(output, rows)
    # A receipt is completed when its evidence is admitted; the row status is the
    # report's own qualification (an exploratory replay stays exploratory).
    completed = sum(1 for entry in entries if entry["status"] == "completed")
    document = {"schema_version": 1, "scope": "offline rebuild from per-cell checkpoints",
                "source": "controller case checkpoints; the fleet is not contacted",
                "planned_cases": len(planned), "salvaged_cases": len(entries),
                "completed_cases": completed, "complete": completed == len(planned),
                "cases": entries}
    (output / "attempt.json").write_text(json.dumps(document, indent=2, sort_keys=True) + "\n")
    return document


def gs(bucket, prefix, key):
    """The object URL of one key under the window prefix."""
    return "gs://%s/%s/%s" % (bucket, prefix.rstrip("/"), key)


def gcloud(arguments, *, impersonate=None):
    argv = ["gcloud", "storage", *arguments]
    if impersonate:
        argv.extend(["--impersonate-service-account=" + impersonate])
    result = subprocess.run(argv, capture_output=True, text=True)
    if result.returncode != 0:
        raise SalvageError("gcloud storage failed: " + result.stderr.strip()[:1024])
    return result.stdout


def listed(cases, *, bucket, prefix, impersonate=None):
    """The case checkpoints present in the bucket."""
    stdout = gcloud(["ls", gs(bucket, prefix, CHECKPOINT + "*.json")],
                    impersonate=impersonate)
    stored = set()
    for line in stdout.splitlines():
        name = line.strip().rsplit("/", 1)[-1]
        if name.endswith(".json"):
            stored.add(name.removesuffix(".json"))
    return sorted(stored & set(cases))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--bucket")
    parser.add_argument("--prefix")
    parser.add_argument("--impersonate")
    parser.add_argument("--staged", type=Path,
                        help="directory holding <case>.json and <case>.tar.gz")
    parser.add_argument("--expected", type=Path, help="JSON list of the window case IDs")
    parser.add_argument("--matrix", type=Path, help="the window's matrix.json")
    parser.add_argument("--payload-limit-bytes", type=int, default=PAYLOAD_LIMIT_BYTES)
    parser.add_argument("--scratch", type=Path, help="parent directory of the extraction scratch")
    args = parser.parse_args(argv)
    if (args.staged is None) == (args.bucket is None):
        parser.error("exactly one of --staged and --bucket is required")
    if args.bucket is not None and not args.prefix:
        parser.error("--bucket requires --prefix")
    matrix = args.matrix.read_text() if args.matrix else None
    with tempfile.TemporaryDirectory(prefix="salvage-source-") as source:
        if matrix is None and args.bucket is not None and args.expected is None:
            # The window matrix lists the planned cases and is what the report
            # consumes; the controller uploads it at startup.
            target = Path(source) / "matrix.json"
            gcloud(["cp", gs(args.bucket, args.prefix, "results/matrix.json"),
                    str(target)], impersonate=args.impersonate)
            matrix = target.read_text()
        if matrix is not None:
            planned = [job["case_id"] for job in json.loads(matrix)["jobs"]]
        elif args.expected:
            planned = json.loads(args.expected.read_text())
        else:
            parser.error("--matrix or --expected is required")
        if args.staged is not None:
            def fetch(case, directory):
                # The staged checkpoints are read only: they stay where they are.
                return Path(args.staged) / (case + ".json"), Path(args.staged) / (case + ".tar.gz")
            available = sorted({path.name.removesuffix(".json")
                                for path in Path(args.staged).glob("*.json")})
        else:
            def fetch(case, directory):
                keys = [CHECKPOINT + case + suffix for suffix in (".json", ".tar.gz")]
                gcloud(["cp", *[gs(args.bucket, args.prefix, key) for key in keys],
                        str(directory)], impersonate=args.impersonate)
                return directory / (case + ".json"), directory / (case + ".tar.gz")
            available = listed(planned, bucket=args.bucket, prefix=args.prefix,
                               impersonate=args.impersonate)
    missing = set(planned) - set(available)
    if missing:
        raise SalvageError("salvage lacks expected cases: " + ", ".join(sorted(missing)))
    document = salvage(planned, output=args.output, fetch=fetch, matrix=matrix,
                       payload_limit=args.payload_limit_bytes, scratch=args.scratch)
    print(json.dumps({key: document[key] for key in
                      ("planned_cases", "salvaged_cases", "completed_cases", "complete")}))
    return 0 if document["complete"] else 1


if __name__ == "__main__":
    sys.exit(main())
