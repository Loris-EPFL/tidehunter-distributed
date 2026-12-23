"""Network counters of a host's RDMA devices, sampled between phases.

GCP's irdma NICs have no `counters/port_xmit_data`, and their `hw_counters`
count RDMA operations, not RDMA bytes. A sample therefore holds the statistics
of each RDMA device's network interface and the irdma operation counts. A
counter that is missing or goes backwards makes that quantity unavailable with a
reason; it never fails a case.
"""
from __future__ import annotations

from pathlib import Path

NETDEV = ("tx_bytes", "rx_bytes", "tx_packets", "rx_packets")
IRDMA = ("OutRdmaReads", "OutRdmaSends", "OutRdmaWrites",
         "InRdmaReads", "InRdmaSends", "InRdmaWrites")
FIELDS = NETDEV + IRDMA


def _read(path):
    try:
        text = path.read_text().strip()
    except OSError as error:
        return None, f"{path}: {type(error).__name__}"
    if not text.isdigit():
        return None, f"{path}: not a counter"
    return int(text), None


def sample(sys_root=Path("/sys")):
    """`{"devices": {name: {field: value}}, "missing": [reason]}` of this host."""
    devices, missing = {}, []
    base = Path(sys_root) / "class" / "infiniband"
    names = sorted(path.name for path in base.glob("*"))
    if not names:
        missing.append(f"{base}: no RDMA device")
    for name in names:
        values = {}
        interfaces = sorted((base / name / "device" / "net").glob("*"))
        if not interfaces:
            missing.append(f"{name}: no network interface")
        for field in NETDEV:
            rows = [_read(path / "statistics" / field) for path in interfaces]
            missing.extend(reason for _, reason in rows if reason)
            if rows and all(reason is None for _, reason in rows):
                values[field] = sum(value for value, _ in rows)
        for field in IRDMA:
            value, reason = _read(base / name / "ports" / "1" / "hw_counters" / field)
            if reason:
                missing.append(reason)
            else:
                values[field] = value
        devices[name] = values
    return {"devices": devices, "missing": missing[:32]}


def delta(before, after):
    """`(totals, reasons)` of one host between two samples, per field.

    A field is in `totals` only when every device has it in both samples and no
    device's value went backwards (a reset or a wrapped counter).
    """
    totals, reasons = {}, {}
    first = (before or {}).get("devices") or {}
    second = (after or {}).get("devices") or {}
    for field in FIELDS:
        if not first or set(first) != set(second):
            reasons[field] = "no comparable samples"
            continue
        rows = [(first[name].get(field), second[name].get(field)) for name in first]
        if any(a is None or b is None for a, b in rows):
            reasons[field] = "counter missing on this host"
        elif any(b < a for a, b in rows):
            reasons[field] = "counter went backwards (reset or wrap)"
        else:
            totals[field] = sum(b - a for a, b in rows)
    return totals, reasons
