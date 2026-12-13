#!/usr/bin/env python3
"""Bounded kernel-log capture and error counts for one boot.

The campaign controller runs this module on every guest as a read-only action;
the launcher runs it over the worker mailbox before teardown as a safety net.
The journal of the current boot is the primary source and ``dmesg`` is the
fallback. At most ``MAX_TEXT_BYTES`` of the newest output is returned, so the
controller archive and the mailbox receipt stay bounded. The counts cover the
returned tail; a truncation is recorded.

Command form, for the guest worker::

    /opt/tidehunter-python/bin/python3 .../experiments/kv-comparison/kernel_logs.py
"""
import json
import re
import selectors
import subprocess
import sys
import time

MAX_TEXT_BYTES = 512 * 1024
MAX_RAW_BYTES = 4 * MAX_TEXT_BYTES
MAX_TOTAL_BYTES = 64 * MAX_TEXT_BYTES
TIMEOUT_SECONDS = 30
COMMANDS = (("journalctl", "-k", "-b", "--no-pager", "--output=short-precise"),
            ("dmesg",))
# Each pattern is a whole line match, so one line counts once per category.
PATTERNS = {
    "bad_page": re.compile(r"Bad page"),
    "bug": re.compile(r"BUG:"),
    "oops": re.compile(r"Oops"),
    "general_protection": re.compile(r"general protection"),
    "internal_error": re.compile(r"Internal Error"),
    "io_error": re.compile(r"I/O error"),
    "nvme_reset_or_timeout": re.compile(r"nvme.*(?:reset|timeout)", re.IGNORECASE),
}


def counts(text):
    """Count every admitted kernel error pattern in ``text``."""
    rows = {name: 0 for name in PATTERNS}
    for line in text.splitlines():
        for name, pattern in PATTERNS.items():
            if pattern.search(line):
                rows[name] += 1
    return rows


def _read_tail(stream, deadline):
    """Read at most the newest MAX_RAW_BYTES, within the deadline."""
    selector = selectors.DefaultSelector()
    selector.register(stream, selectors.EVENT_READ)
    tail = bytearray()
    total = 0
    try:
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or total >= MAX_TOTAL_BYTES:
                break
            if not selector.select(min(remaining, 1.0)):
                if stream.closed:
                    break
                continue
            chunk = stream.read(65536)
            if not chunk:
                break
            total += len(chunk)
            tail += chunk
            if len(tail) > MAX_RAW_BYTES:
                del tail[:len(tail) - MAX_RAW_BYTES]
    finally:
        selector.close()
    return bytes(tail), total


def _run(argv):
    """Return the newest bounded bytes of one command, or raise."""
    process = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    try:
        tail, total = _read_tail(process.stdout, time.monotonic() + TIMEOUT_SECONDS)
    finally:
        if process.poll() is None:
            process.kill()
        process.wait(timeout=5)
    return tail, total


def capture(runner=None):
    """Return the newest kernel text with its source and capture state."""
    runner = runner or _run
    errors = []
    for argv in COMMANDS:
        try:
            raw, total = runner(list(argv))
        except Exception as exc:  # a missing tool or a refused read is evidence
            errors.append({"command": argv[0], "error": type(exc).__name__ + ": " + str(exc)[:300]})
            continue
        if not raw:
            errors.append({"command": argv[0], "error": "empty output"})
            continue
        if len(raw) > MAX_TEXT_BYTES:
            raw = raw[-MAX_TEXT_BYTES:]
        text = raw.decode("utf-8", "replace")
        return {"schema_version": 1, "source": argv[0], "text": text,
                "bytes": len(raw), "captured_bytes": total,
                "truncated": total > len(raw), "errors": errors}
    return {"schema_version": 1, "source": None, "text": "", "bytes": 0,
            "captured_bytes": 0, "truncated": False, "errors": errors}


def document(runner=None):
    """The JSON document the controller stores and the launcher submits."""
    result = capture(runner)
    result["counts"] = counts(result["text"])
    return result


def main():
    document_value = document()
    compact = {key: value for key, value in document_value.items() if key != "text"}
    compact["text"] = document_value["text"]
    sys.stdout.write(json.dumps(compact, sort_keys=True) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
