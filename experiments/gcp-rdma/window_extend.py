#!/usr/bin/env python3
"""Extend a live fair window through the controller's local deadline file.

The guest side (`apply`) validates and atomically advances the local deadline
file under the coordinator's results directory. The operator side (`extend`)
re-runs the fair budget gate at the window's measured spend, then sends the
same bounded `apply` command through the existing mailbox shell/Python path.
The controller never polls an object store: it only re-reads its local file.
"""
import argparse
import json
import os
from pathlib import Path
import sys
import tempfile
import time
from datetime import datetime, timezone

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent / "kv-comparison"))

MAX_EXTENSION_REASON = "requested extension exceeds the configured maximum"


class ExtensionError(RuntimeError):
    """A refused extension carrying the operator-visible reason."""


def _parse_utc(value, name):
    if not isinstance(value, str):
        raise ExtensionError(name + " must be a UTC timestamp string")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ExtensionError("invalid " + name) from exc
    if parsed.tzinfo is None or parsed.utcoffset().total_seconds() != 0:
        raise ExtensionError(name + " must carry an explicit UTC timezone")
    return parsed.timestamp()


def _iso(epoch):
    return datetime.fromtimestamp(epoch, timezone.utc).isoformat()


def read_deadline_file(path):
    """Read and minimally validate the controller's local deadline file."""
    try:
        document = json.loads(Path(path).read_text())
    except (OSError, ValueError) as exc:
        raise ExtensionError("deadline file unreadable: " + str(path)) from exc
    if not isinstance(document, dict) or document.get("schema_version") != 1:
        raise ExtensionError("deadline file has an unknown schema")
    base = _parse_utc(document.get("base_deadline_utc"), "base_deadline_utc")
    current = _parse_utc(document.get("deadline_utc"), "deadline_utc")
    max_ext = document.get("max_extension_seconds")
    reserve = document.get("export_reserve_seconds")
    if (type(max_ext) is not int or max_ext < 0
            or type(reserve) is not int or reserve < 0):
        raise ExtensionError("deadline file lacks valid extension limits")
    if current < base - 1e-6 or current > base + max_ext + 1e-6:
        raise ExtensionError("deadline file deadline is outside its bounds")
    return document, base, current, max_ext, reserve


def extension_decision(document, minutes, *, now=None):
    """Pure decision for one requested extension in minutes."""
    if type(minutes) is not int or minutes <= 0:
        return {"allowed": False, "status": "refused",
                "reason": "minutes must be a positive integer"}
    if not isinstance(document, dict) or document.get("schema_version") != 1:
        return {"allowed": False, "status": "refused",
                "reason": "deadline file has an unknown schema"}
    try:
        base = _parse_utc(document.get("base_deadline_utc"), "base_deadline_utc")
        current = _parse_utc(document.get("deadline_utc"), "deadline_utc")
    except ExtensionError as exc:
        return {"allowed": False, "status": "refused", "reason": str(exc)}
    max_ext = document.get("max_extension_seconds")
    reserve = document.get("export_reserve_seconds")
    if (type(max_ext) is not int or max_ext < 0
            or type(reserve) is not int or reserve < 0):
        return {"allowed": False, "status": "refused",
                "reason": "deadline file lacks valid extension limits"}
    if current < base - 1e-6 or current > base + max_ext + 1e-6:
        return {"allowed": False, "status": "refused",
                "reason": "deadline file deadline is outside its bounds"}
    now = time.time() if now is None else float(now)
    if now >= current - reserve:
        return {"allowed": False, "status": "refused",
                "reason": "export reserve has started",
                "current_deadline_utc": _iso(current)}
    new_deadline = current + minutes * 60
    max_deadline = base + max_ext
    if new_deadline > max_deadline + 1e-6:
        return {"allowed": False, "status": "refused",
                "reason": MAX_EXTENSION_REASON,
                "current_deadline_utc": _iso(current),
                "max_deadline_utc": _iso(max_deadline)}
    extension_seconds = int(round(new_deadline - base))
    return {"allowed": True, "status": "extended", "minutes": minutes,
            "current_deadline_utc": _iso(current),
            "deadline_utc": _iso(new_deadline),
            "base_deadline_utc": _iso(base),
            "extension_seconds": extension_seconds,
            "max_extension_seconds": max_ext,
            "export_reserve_seconds": reserve}


def apply_extension(path, minutes, *, now=None):
    """Validate and atomically advance one local controller deadline file."""
    path = Path(path)
    document, _, _, _, _ = read_deadline_file(path)
    decision = extension_decision(document, minutes, now=now)
    if not decision.get("allowed"):
        raise ExtensionError(decision.get("reason", "extension refused"))
    now = time.time() if now is None else float(now)
    document = dict(document)
    document["deadline_utc"] = decision["deadline_utc"]
    document["updated_utc"] = _iso(now)
    history = list(document.get("extensions") or ())
    history.append({"requested_utc": _iso(now), "minutes": minutes,
                    "deadline_utc": decision["deadline_utc"]})
    document["extensions"] = history
    raw = json.dumps(document, indent=2, sort_keys=True) + "\n"
    descriptor, temporary = tempfile.mkstemp(
        prefix=".deadline-", suffix=".json", dir=str(path.parent))
    try:
        with os.fdopen(descriptor, "w") as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass
    return decision


def _guest_apply(args):
    try:
        decision = apply_extension(args.deadline_file, args.minutes,
                                   now=args.now)
    except Exception as exc:
        print(json.dumps({"status": "refused", "reason": str(exc)},
                         sort_keys=True))
        return 3
    print(json.dumps(decision, sort_keys=True))
    return 0


def _log(path, record):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a") as stream:
        stream.write(json.dumps(record, sort_keys=True) + "\n")


def _live_mailbox(go):
    import gcp_api
    import gcp_runtime
    arguments = go["arguments"]
    state = json.loads((Path(arguments["output"]) / "state.json").read_text())
    fleet = state["children"]["fleet"]
    hosts = sorted((item["fleet"] for item in fleet["instances"]),
                   key=lambda host: host["index"])
    config = arguments["config"]
    api = gcp_api.GoogleApi(config["project_id"])
    mailbox = gcp_runtime.RemoteMailbox(
        api, config["bucket"], fleet["run_id"], hosts,
        fleet.get("source_sha256") or state["source_sha256"],
        fleet["deadline"])
    return mailbox, state, fleet


def extend_window(go_path, minutes, *, mailbox=None, now=None, log_path=None,
                  dry_run=False):
    """Budget-admit and send the guest deadline extension for one active GO."""
    import fair_campaign
    import gcp_runtime
    go = json.loads(Path(go_path).read_text())
    arguments = go["arguments"]
    output = Path(arguments["output"])
    record = {
        "schema_version": 1,
        "requested_utc": _iso(time.time() if now is None else now),
        "go": str(Path(go_path)),
        "minutes": minutes,
        "status": "refused",
    }
    target_log = Path(log_path) if log_path else output / "extension-decisions.jsonl"
    try:
        spec = arguments["spec"]
        budget_path = go.get("budget_document")
        if not budget_path:
            raise ExtensionError("GO has no budget document")
        budget_value = json.loads(Path(budget_path).read_text())
        gate = fair_campaign.admit_window_extension(
            spec, arguments.get("skip_case_ids", ()),
            budget_value=budget_value,
            watch_stop_usd=go.get("watch_stop_usd"),
            extension_seconds=minutes * 60)
        record["budget_gate"] = gate
        if mailbox is None:
            mailbox, _state, fleet = _live_mailbox(go)
        else:
            state = json.loads((output / "state.json").read_text())
            fleet = state["children"]["fleet"]
        deadline_file = (gcp_runtime.RUN_DATA_ROOT + "/" + fleet["run_id"]
                         + "/results/deadline.json")
        package_root = "/mnt/tidehunter/" + fleet["run_id"] + "/package"
        argv = [gcp_runtime.GUEST_PYTHON,
                package_root + "/source/experiments/gcp-rdma/window_extend.py",
                "apply", "--deadline-file", deadline_file,
                "--minutes", str(minutes)]
        operation_id = "extend-" + str(time.time_ns())
        record.update(fleet_run_id=fleet["run_id"],
                      deadline_file=deadline_file)
        if dry_run:
            record.update(status="dry_run", allowed=True)
            _log(target_log, record)
            return record
        reference = mailbox.submit(
            0, argv, operation_id=operation_id, timeout_seconds=60)
        terminal = mailbox.wait(reference, timeout_seconds=60)
        stdout = terminal.get("stdout", "") if isinstance(terminal, dict) else ""
        parsed = None
        for line in reversed(str(stdout).splitlines()):
            line = line.strip()
            if not line:
                continue
            try:
                parsed = json.loads(line)
                break
            except ValueError:
                continue
        if terminal.get("exit_code") != 0 or not isinstance(parsed, dict) \
                or parsed.get("status") != "extended":
            reason = (parsed or {}).get("reason") if isinstance(parsed, dict) else None
            raise ExtensionError(reason or (
                "guest refused extension (exit "
                + str(terminal.get("exit_code")) + ")"))
        record.update(status="extended", decision=parsed)
    except Exception as exc:
        record.update(status="refused", reason=str(exc))
        _log(target_log, record)
        raise ExtensionError(str(exc)) from exc
    _log(target_log, record)
    return record


def main(argv=None):
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)
    apply_parser = sub.add_parser("apply")
    apply_parser.add_argument("--deadline-file", required=True)
    apply_parser.add_argument("--minutes", type=int, required=True)
    apply_parser.add_argument("--now", type=float)
    extend_parser = sub.add_parser("extend")
    extend_parser.add_argument("--go", required=True)
    extend_parser.add_argument("--minutes", type=int, required=True)
    extend_parser.add_argument("--log")
    extend_parser.add_argument("--now", type=float)
    extend_parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    if args.command == "apply":
        return _guest_apply(args)
    try:
        record = extend_window(args.go, args.minutes, now=args.now,
                               log_path=args.log, dry_run=args.dry_run)
    except Exception as exc:
        print(json.dumps({"status": "refused", "reason": str(exc)},
                         sort_keys=True))
        return 3
    print(json.dumps(record, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
