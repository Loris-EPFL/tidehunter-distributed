#!/usr/bin/env python3
"""Check every measured number in supervisor-brief-v5 against the copied inputs.

Read-only. Columns are selected by header name, never by position.
Run from this directory:  ../../../../../.venv/bin/python -B check_numbers.py
Writes nothing; prints one line per asserted value and a summary.
"""
import csv
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
FAILS = []
CHECKS = 0


def rows(name):
    with (HERE / name).open(newline="") as handle:
        return list(csv.DictReader(handle))


def num(row, column):
    return float(row[column])


def near(label, got, want, tol):
    global CHECKS
    CHECKS += 1
    if abs(got - want) <= tol:
        print(f"PASS {label}: {got} ~ {want} (tol {tol})")
    else:
        FAILS.append(f"{label}: got {got}, want {want} (tol {tol})")
        print(f"FAIL {label}: got {got}, want {want} (tol {tol})")


def put(rows_, tier, c):
    hits = [r for r in rows_ if r["tier"] == tier and int(r["c"]) == c
            and int(r["coordinator_cache_bytes"]) == 0 and r["arm"] == "prewritten"]
    assert len(hits) == 1, (tier, c, len(hits))
    return hits[0]


def replay(rows_, tier, n, k):
    hits = [r for r in rows_ if r["tier"] == tier and int(r["N"]) == n
            and int(r["K"]) == k and int(r["coordinator_cache_bytes"]) == 0]
    assert len(hits) == 1, (tier, n, k, len(hits))
    return hits[0]


def amp(rows_, tier, workload, point):
    hits = [r for r in rows_ if r["tier"] == tier and r["workload"] == workload
            and r["point"] == point]
    assert len(hits) == 1, (tier, workload, point, len(hits))
    return hits[0]


puts = rows("puts.csv")
print("== Table 2 and section 8.1: 512 B puts ==")
for c, native_rate, sync_rate, native_p99, sync_p99 in [
    (8, 95763.98, 78021.79, 111.250, 130.982),
    (16, 121511.6, 111634.4, 206.947, 215.211),
    (32, 134974.0, 128741.9, 511.935, 556.974),
    (64, 152018.4, 150016.9, 1730.799, 1755.398),
]:
    n = put(puts, "native", c)
    s = put(puts, "synchronous", c)
    near(f"puts c{c} native ops/s", num(n, "ops_per_s"), native_rate, 0.6)
    near(f"puts c{c} synchronous ops/s", num(s, "ops_per_s"), sync_rate, 0.6)
    near(f"puts c{c} native p99 us", num(n, "p99_us"), native_p99, 0.01)
    near(f"puts c{c} synchronous p99 us", num(s, "p99_us"), sync_p99, 0.01)

near("puts c64 native mean inflight", num(put(puts, "native", 64), "mean_inflight"), 61.25, 0.01)
near("puts c64 synchronous mean inflight",
     num(put(puts, "synchronous", 64), "mean_inflight"), 61.46, 0.01)

print("== Section 8.1 knee rule: every doubling >= 11% rate and >= 64% p99 ==")
for tier in ("native", "synchronous"):
    previous = None
    for c in (8, 16, 32, 64):
        current = put(puts, tier, c)
        if previous is not None:
            rate_gain = (num(current, "ops_per_s") / num(previous, "ops_per_s") - 1.0) * 100.0
            p99_gain = (num(current, "p99_us") / num(previous, "p99_us") - 1.0) * 100.0
            CHECKS += 2
            if rate_gain >= 11.0:
                print(f"PASS {tier} rate gain c{previous['c']}->c{c}: {rate_gain:.1f}%")
            else:
                FAILS.append(f"{tier} rate gain {rate_gain:.1f}%")
            if p99_gain >= 64.0:
                print(f"PASS {tier} p99 gain c{previous['c']}->c{c}: {p99_gain:.1f}%")
            else:
                FAILS.append(f"{tier} p99 gain {p99_gain:.1f}%")
        previous = current

replay_n = rows("replay-n.csv")
print("== Table 3 and sections 8.2/8.3: replay ==")
for label, tier, rate, p99 in [
    ("N4K1", "native", 94.414, 45.520),
    ("N4K1", "synchronous", 95.447, 44.020),
    ("N16K1", "native", 91.489, 172.386),
    ("N16K1", "synchronous", 91.169, 169.251),
    ("N64K1", "native", 92.345, 171.697),
    ("N64K1", "synchronous", 91.548, 163.541),
]:
    n = 4 if label == "N4K1" else 16 if label == "N16K1" else 64
    row = replay(replay_n, tier, n, 1)
    near(f"replay {label} {tier} rep/s", num(row, "trace_repetitions_per_s"), rate, 0.01)
    near(f"replay {label} {tier} get p99 us", num(row, "get_p99_us"), p99, 0.01)

replay_k = rows("replay-k.csv")
for label, tier, k, rate, p99 in [
    ("K2", "native", 2, 131.929, 203.266),
    ("K2", "synchronous", 2, 131.691, 183.644),
    ("K4", "native", 4, 160.696, 232.103),
    ("K4", "synchronous", 4, 160.936, 215.463),
    ("K8", "native", 8, 182.577, 263.898),
    ("K8", "synchronous", 8, 182.981, 252.701),
]:
    row = replay(replay_k, tier, 16, k)
    near(f"replay {label} N16 {tier} rep/s", num(row, "trace_repetitions_per_s"), rate, 0.01)
    near(f"replay {label} N16 {tier} get p99 us", num(row, "get_p99_us"), p99, 0.01)

print("== Table 4 and section 8.4: bytes per value byte ==")
amp_rows = rows("amplification.csv")
for tier, point, wal, device in [
    ("native", "c8", 5.636276, 5.678),
    ("synchronous", "c8", 5.715576, 5.769),
    ("native", "c16", 3.194031, 3.229568),
    ("synchronous", "c16", 3.506851, 3.545044),
    ("native", "c32", 2.378830, 2.416),
    ("synchronous", "c32", 2.533844, 2.574),
    ("native", "c64", 1.819046, 1.852),
    ("synchronous", "c64", 1.952560, 1.986),
]:
    row = amp(amp_rows, tier, "put", point)
    near(f"amplification put {point} {tier} WAL", num(row, "wal_bytes_per_payload_byte"), wal, 0.0006)
    near(f"amplification put {point} {tier} device",
         num(row, "device_bytes_per_payload_byte"), device, 0.0006)

for tier in ("native", "synchronous"):
    row = amp(amp_rows, tier, "replay", "N16/K1")
    near(f"amplification replay {tier} WAL", num(row, "wal_bytes_per_payload_byte"), 1.072489, 0.000001)
    device = 1.075985 if tier == "native" else 1.076325
    near(f"amplification replay {tier} device", num(row, "device_bytes_per_payload_byte"), device, 0.000001)

print("== Section 8.4: padding share of the encoded size ==")
near("padding share %", (536576 - 532292) / 532292 * 100.0, 0.80, 0.005)

print("== Section 2: entries per 1 GiB index fragment ==")
gib = 1024 ** 3
near("entries per cell at 32 B keys (millions)", gib / (32 + 48) / 1e6, 13.4, 0.05)
near("entries per cell at 8 B keys (millions)", gib / (8 + 48) / 1e6, 19.2, 0.05)
near("native entries at 32 B keys (millions)", gib / (32 + 12) / 1e6, 24.4, 0.05)
near("native entries at 8 B keys (millions)", gib / (8 + 12) / 1e6, 53.7, 0.05)


print("== Sections 11-12: cross-store prose and figure data ==")
import json
from statistics import fmean

cross_old = json.loads((HERE / "cross-figure-manifest-v3.json").read_text())
cross_new = json.loads((HERE / "merged-cross-figure-manifest.json").read_text())
hist_old = json.loads((HERE / "historical-all-stores-evidence-v3.json").read_text())
hist_new = json.loads((HERE / "historical-all-stores-evidence.json").read_text())
new_cells = json.loads((HERE / "new-campaign-cells.json").read_text())
pair = json.loads((HERE / "pair-evidence.json").read_text())


def old_cross(figure, backend, operation, tier, size):
    hits = [p for p in cross_old["figures"][figure]
            if p["backend"] == backend and p["operation"] == operation
            and p["tier"] == tier and p["size"] == size]
    assert len(hits) == 1, (figure, backend, operation, tier, size)
    return hits[0]


def cells(campaign, tier, profile, size):
    hits = [c for c in new_cells["cells"] if c["campaign"] == campaign and c["tier"] == tier
            and c["profile"] == profile and c["size"] == size and c["concurrency"] == 16
            and c["coordinator_cache_bytes"] == 0]
    assert hits, (campaign, tier, profile, size)
    hits.sort(key=lambda c: c["repeat"])
    assert [c["repeat"] for c in hits] == list(range(len(hits)))
    return hits


def mean_rate_per_machine(tier, profile, size, owners=5):
    return fmean(c["rate"] for c in cells("five-owner", tier, profile, size)) / owners


def mean_metric(tier, profile, size, key):
    return fmean(c[key] for c in cells("five-owner", tier, profile, size))


# Section 11 prose.
near("xwrites 1 KiB TideHunter k/s/machine", mean_rate_per_machine("native", "write-concurrent", 1024) / 1000, 19.0, 0.05)
near("xwrites 1 KiB Kvrocks k/s/machine",
     old_cross("cross-writes", "kvrocks", "put", "page cache", 1024)["rate_per_device"] / 1000, 28.0, 0.05)
near("xwrites 64 KiB TideHunter k/s/machine", mean_rate_per_machine("native", "write-concurrent", 65536) / 1000, 7.1, 0.05)
near("xwrites 64 KiB Kvrocks k/s/machine",
     old_cross("cross-writes", "kvrocks", "put", "page cache", 65536)["rate_per_device"] / 1000, 6.1, 0.05)
near("xwrites 1 KiB TideHunter sync k/s/machine", mean_rate_per_machine("synchronous", "write-concurrent", 1024) / 1000, 14.4, 0.05)
near("xwrites 1 KiB Kvrocks sync k/s/machine",
     old_cross("cross-writes", "kvrocks", "put", "synced/FUA", 1024)["rate_per_device"] / 1000, 10.0, 0.05)
near("xwrites 1 KiB Valkey sync k/s/machine",
     old_cross("cross-writes", "valkey_rdma", "put", "synced/FUA", 1024)["rate_per_device"] / 1000, 16.7, 0.05)
near("xwrites 64 KiB TideHunter sync k/s/machine", mean_rate_per_machine("synchronous", "write-concurrent", 65536) / 1000, 4.5, 0.05)
near("xwrites 64 KiB Kvrocks sync k/s/machine",
     old_cross("cross-writes", "kvrocks", "put", "synced/FUA", 65536)["rate_per_device"] / 1000, 3.6, 0.05)
near("xwrites 64 KiB Valkey sync k/s/machine",
     old_cross("cross-writes", "valkey_rdma", "put", "synced/FUA", 65536)["rate_per_device"] / 1000, 6.8, 0.05)
near("xwrites 1 KiB TideHunter sync p99 ms", mean_metric("synchronous", "write-concurrent", 1024, "p99_us") / 1000, 0.47, 0.005)
near("xwrites 64 KiB TideHunter sync p99 ms", mean_metric("synchronous", "write-concurrent", 65536, "p99_us") / 1000, 1.35, 0.005)
share = []
for size in (1024, 65536):
    th = mean_rate_per_machine("synchronous", "write-concurrent", size)
    valve = old_cross("cross-writes", "valkey_rdma", "put", "synced/FUA", size)["rate_per_device"]
    share.append(th / valve * 100.0)
near("xwrites TideHunter share of Valkey min %", min(share), 67.0, 0.5)
near("xwrites TideHunter share of Valkey max %", max(share), 86.0, 0.5)
near("xreads 1 KiB TideHunter k/s/machine", mean_rate_per_machine("synchronous", "read-concurrent", 1024) / 1000, 31.5, 0.05)
near("xreads 1 KiB TideHunter native k/s/machine", mean_rate_per_machine("native", "read-concurrent", 1024) / 1000, 31.8, 0.05)
near("xreads 1 KiB TideHunter p50 us", mean_metric("synchronous", "read-concurrent", 1024, "p50_us"), 40.0, 0.5)
near("xreads 1 KiB TideHunter native p50 us", mean_metric("native", "read-concurrent", 1024, "p50_us"), 40.0, 0.5)
near("xreads 1 KiB Kvrocks k/s/machine",
     old_cross("cross-reads", "kvrocks", "read", "synced/FUA", 1024)["rate_per_device"] / 1000, 29.4, 0.05)
near("xreads 1 KiB Kvrocks p50 us",
     old_cross("cross-reads", "kvrocks", "read", "synced/FUA", 1024)["p50"], 92.0, 0.5)
near("xreads 1 KiB Valkey k/s/machine",
     old_cross("cross-reads", "valkey_rdma", "read", "synced/FUA", 1024)["rate_per_device"] / 1000, 43.2, 0.05)
near("xreads 1 KiB Valkey p50 us",
     old_cross("cross-reads", "valkey_rdma", "read", "synced/FUA", 1024)["p50"], 47.0, 0.5)
near("xreads 64 KiB TideHunter k/s/machine", mean_rate_per_machine("synchronous", "read-concurrent", 65536) / 1000, 23.3, 0.05)
near("xreads 64 KiB TideHunter native k/s/machine", mean_rate_per_machine("native", "read-concurrent", 65536) / 1000, 22.8, 0.05)
near("xreads 64 KiB TideHunter p50 us", mean_metric("synchronous", "read-concurrent", 65536, "p50_us"), 70.0, 0.5)
near("xreads 64 KiB TideHunter p99 us", mean_metric("synchronous", "read-concurrent", 65536, "p99_us"), 122.0, 0.5)
near("xreads 64 KiB TideHunter native p50 us", mean_metric("native", "read-concurrent", 65536, "p50_us"), 71.0, 0.5)
near("xreads 64 KiB TideHunter native p99 us", mean_metric("native", "read-concurrent", 65536, "p99_us"), 126.0, 0.5)
near("xreads 64 KiB Valkey k/s/machine",
     old_cross("cross-reads", "valkey_rdma", "read", "synced/FUA", 65536)["rate_per_device"] / 1000, 18.7, 0.05)
near("xreads 64 KiB Kvrocks k/s/machine",
     old_cross("cross-reads", "kvrocks", "read", "synced/FUA", 65536)["rate_per_device"] / 1000, 12.1, 0.05)
near("callers per storage machine", 16 / 5, 3.2, 0.01)

# Figure data: every plotted cross-store point equals its input. TideHunter exists
# only at 1 KiB and 64 KiB; the other stores keep the v3 four-size points.
for figure in ("cross-writes", "cross-reads"):
    rows_ = cross_new["points"][figure]
    assert len(rows_) == (20 if figure == "cross-writes" else 12), (figure, len(rows_))
    tide = [p for p in rows_ if p["backend"] == "tidehunter_nvme_rdma"]
    assert sorted({p["size"] for p in tide}) == [1024, 65536], (figure, tide)
    assert all(p["new"] for p in tide)
    assert sorted({p["size"] for p in rows_}) == [512, 1024, 4096, 65536]
    for p in rows_:
        if p["new"]:
            assert p["backend"] == "tidehunter_nvme_rdma"
            assert p["size"] in (1024, 65536)
            assert len(p["case_ids"]) == p["runs"]
            CHECKS += 3
            profile = "write-concurrent" if p["operation"] == "put" else "read-concurrent"
            for metric, want in [("rate_dev", mean_rate_per_machine(p["tier"], profile, p["size"])),
                                 ("p50", mean_metric(p["tier"], profile, p["size"], "p50_us")),
                                 ("p99", mean_metric(p["tier"], profile, p["size"], "p99_us"))]:
                if abs(p[metric] - want) > 1e-6:
                    FAILS.append(f"cross figure {figure} {metric} {p['size']}")
                    print(f"FAIL cross figure {figure} {metric} {p['size']}: {p[metric]} != {want}")
                else:
                    print(f"PASS cross figure {figure} {metric} {p['size']}")
        else:
            assert p["backend"] != "tidehunter_nvme_rdma"
            old = old_cross(figure, p["backend"], p["operation"], p["tier"], p["size"])
            CHECKS += 3
            for metric, key in [("rate_dev", "rate_per_device"), ("p50", "p50"), ("p99", "p99")]:
                if abs(p[metric] - old[key]) > 1e-9:
                    FAILS.append(f"cross old figure {figure} {metric} {p['size']}")
                    print(f"FAIL cross old figure {figure} {metric} {p['size']}")
                else:
                    print(f"PASS cross old figure {figure} {metric} {p['size']}")

removed = cross_new["removed_old_points"]
CHECKS += 1
if len(removed) != 6:
    FAILS.append(f"removed old TideHunter points: {len(removed)}")
else:
    print("PASS six old TideHunter points removed")

# Section 12: single-vs-distributed matched pairs.
assert len(pair["pairs"]) == 20
assert pair["client_loop_ceiling"]["calls_per_second"] == [220000, 230000]
CHECKS += 5
for key, want in [("client_shards", 1), ("callers", 16), ("coordinator_cache_bytes", 0),
                  ("distributed_owners", 5), ("single_owners", 1)]:
    if pair["contract"][key] != want:
        FAILS.append(f"pair contract {key}: {pair['contract'][key]}")
    else:
        print(f"PASS pair contract {key}")


def pair_find(profile, size, tier):
    hits = [p for p in pair["pairs"] if p["profile"] == profile and p["size"] == size
            and p["tier"] == tier]
    assert len(hits) == 1, (profile, size, tier)
    return hits[0]


def pv(profile, size, tier, side, key):
    return pair_find(profile, size, tier)[side][key]


for p in pair["pairs"]:
    assert p["tier"] in ("Native", "Synchronous")
    assert p["runs"] == (3 if p["size"] == 8192 else 1)
    for side, campaign, tier in [
            ("single", "native-twin", "page_cache" if p["tier"] == "Native" else "group_barrier"),
            ("distributed", "five-owner", "native" if p["tier"] == "Native" else "synchronous")]:
        profile = "write-concurrent" if p["profile"] == "write" else "read-concurrent"
        cc = cells(campaign, tier, profile, p["size"])
        assert [c["repeat"] for c in cc] == p["repeats"]
        CHECKS += 4
        for metric, key in [("rate", "rate"), ("p50", "p50_us"), ("p99", "p99_us"),
                            ("mean_inflight", "mean_inflight")]:
            want = fmean(c[key] for c in cc)
            if abs(p[side][metric] - want) > 1e-6:
                FAILS.append(f"pair {p['profile']} {p['size']} {p['tier']} {side} {metric}")
                print(f"FAIL pair {p['profile']} {p['size']} {p['tier']} {side} {metric}")
            else:
                print(f"PASS pair {p['profile']} {p['size']} {p['tier']} {side} {metric}")

near("pair read 8K single page k/s", pv("read", 8192, "Native", "single", "rate") / 1000, 221.0, 0.5)
near("pair read 8K dist native k/s", pv("read", 8192, "Native", "distributed", "rate") / 1000, 181.0, 0.5)
near("pair read 8K single group k/s", pv("read", 8192, "Synchronous", "single", "rate") / 1000, 221.0, 0.5)
near("pair read 8K dist sync k/s", pv("read", 8192, "Synchronous", "distributed", "rate") / 1000, 183.0, 0.5)
near("pair read 64K single page k/s", pv("read", 65536, "Native", "single", "rate") / 1000, 202.0, 0.5)
near("pair read 64K dist native k/s", pv("read", 65536, "Native", "distributed", "rate") / 1000, 114.0, 0.5)
near("pair read 64K single group k/s", pv("read", 65536, "Synchronous", "single", "rate") / 1000, 185.0, 0.5)
near("pair read 64K dist sync k/s", pv("read", 65536, "Synchronous", "distributed", "rate") / 1000, 116.0, 0.5)
near("pair write 1K single page k/s", pv("write", 1024, "Native", "single", "rate") / 1000, 222.0, 0.5)
near("pair write 1K dist native k/s", pv("write", 1024, "Native", "distributed", "rate") / 1000, 95.0, 0.5)
near("pair write 1K single group k/s", pv("write", 1024, "Synchronous", "single", "rate") / 1000, 115.0, 0.5)
near("pair write 1K dist sync k/s", pv("write", 1024, "Synchronous", "distributed", "rate") / 1000, 72.0, 0.5)
near("pair write 64K single group k/s", pv("write", 65536, "Synchronous", "single", "rate") / 1000, 13.2, 0.05)
near("pair write 64K dist sync k/s", pv("write", 65536, "Synchronous", "distributed", "rate") / 1000, 22.7, 0.05)
near("pair write 64K sync ratio", pv("write", 65536, "Synchronous", "distributed", "rate")
     / pv("write", 65536, "Synchronous", "single", "rate"), 1.72, 0.01)
for label, profile, size, tier, side, want in [
        ("read 8K single page inflight", "read", 8192, "Native", "single", 0.54),
        ("read 8K dist native inflight", "read", 8192, "Native", "distributed", 9.1),
        ("read 8K single group inflight", "read", 8192, "Synchronous", "single", 0.43),
        ("read 8K dist sync inflight", "read", 8192, "Synchronous", "distributed", 9.0),
        ("read 64K single page inflight", "read", 65536, "Native", "single", 2.9),
        ("read 64K single group inflight", "read", 65536, "Synchronous", "single", 2.55),
        ("read 64K dist native inflight", "read", 65536, "Native", "distributed", 8.6),
        ("read 64K dist sync inflight", "read", 65536, "Synchronous", "distributed", 8.6),
        ("write 1K single page inflight", "write", 1024, "Native", "single", 0.71),
        ("write 1K dist native inflight", "write", 1024, "Native", "distributed", 13.8),
        ("write 1K single group inflight", "write", 1024, "Synchronous", "single", 12.5),
        ("write 1K dist sync inflight", "write", 1024, "Synchronous", "distributed", 14.5),
        ("write 64K dist sync inflight", "write", 65536, "Synchronous", "distributed", 14.7),
        ("write 64K single group inflight", "write", 65536, "Synchronous", "single", 15.0)]:
    near(f"pair {label}", pv(profile, size, tier, side, "mean_inflight"), want, 0.05)
for label, profile, size, tier, side, p50, p99 in [
        ("read 8K single page", "read", 8192, "Native", "single", 2.4, 3.7),
        ("read 8K single group", "read", 8192, "Synchronous", "single", 1.9, 3.0),
        ("read 8K dist native", "read", 8192, "Native", "distributed", 45.5, 86.6),
        ("read 8K dist sync", "read", 8192, "Synchronous", "distributed", 44.8, 84.8),
        ("write 64K single group", "write", 65536, "Synchronous", "single", 1117.0, 1443.0),
        ("write 64K dist sync", "write", 65536, "Synchronous", "distributed", 598.0, 1347.0)]:
    near(f"pair {label} p50", pv(profile, size, tier, side, "p50"), p50, 0.5)
    near(f"pair {label} p99", pv(profile, size, tier, side, "p99"), p99, 0.5)
cc = cells("five-owner", "native", "read-concurrent", 1024)[0]
near("pair native 1K mean latency us", cc["mean_inflight"] / cc["rate"] * 1e6, 44.0, 0.5)
cc256 = cells("five-owner", "native", "read-concurrent", 256)[0]
near("pair 256 mean latency us", cc256["mean_inflight"] / cc256["rate"] * 1e6, 44.6, 0.5)
ccs = cells("five-owner", "synchronous", "read-concurrent", 1024)[0]
near("pair sync 1K rate k/s", ccs["rate"] / 1000, 157.6, 0.05)
near("pair sync 1K inflight", ccs["mean_inflight"], 6.90, 0.005)
near("pair sync 1K mean latency us", ccs["mean_inflight"] / ccs["rate"] * 1e6, 43.8, 0.5)
near("pair callers per storage machine", 16 / 5, 3.2, 0.01)
reads = [c for c in new_cells["cells"] if c["operation"] == "read"]
puts = [c for c in new_cells["cells"] if c["operation"] == "put"]
CHECKS += 2
if {c["measurement_operations"] for c in reads} != {8192}:
    FAILS.append("read measurement operations")
else:
    print("PASS read measurement operations 8192")
if {c["measurement_operations"] for c in puts} != {4096}:
    FAILS.append("write measurement operations")
else:
    print("PASS write measurement operations 4096")
near("pair window min ms", min(c["elapsed_seconds"] for c in new_cells["cells"]) * 1000, 18.0, 0.5)
near("pair window max ms", max(c["elapsed_seconds"] for c in new_cells["cells"]) * 1000, 311.0, 0.5)
near("pair read window min ms", min(c["elapsed_seconds"] for c in reads) * 1000, 36.0, 0.5)
near("pair read window max ms", max(c["elapsed_seconds"] for c in reads) * 1000, 72.0, 0.5)
for label, size, rate, inflight in [("1K", 1024, 159.0, 7.00),
                                    ("256", 256, 197.9, 8.83)]:
    cc = cells("five-owner", "native", "read-concurrent", size)[0]
    near(f"pair distributed native read {label} k/s", cc["rate"] / 1000, rate, 0.05)
    near(f"pair distributed native read {label} inflight", cc["mean_inflight"], inflight, 0.005)
cc = cells("five-owner", "native", "read-concurrent", 8192)[0]
near("pair distributed native read 8K r0 k/s", cc["rate"] / 1000, 182.9, 0.05)
near("pair distributed native read 8K r0 inflight", cc["mean_inflight"], 9.33, 0.005)
_dist_read_p50 = [c["p50_us"] for c in new_cells["cells"]
                  if c["campaign"] == "five-owner" and c["profile"] == "read-concurrent"
                  and c["size"] <= 8192]
near("pair distributed read p50 min", min(_dist_read_p50), 39.6, 0.05)
near("pair distributed read p50 max", max(_dist_read_p50), 45.9, 0.05)
_native_read_inflight = [c["mean_inflight"] for c in new_cells["cells"]
                         if c["campaign"] == "native-twin" and c["profile"] == "read-concurrent"
                         and c["size"] <= 8192]
near("pair single read inflight min", min(_native_read_inflight), 0.28, 0.005)
near("pair single read inflight max", max(_native_read_inflight), 0.56, 0.005)
_other_hist = [p for p in hist_old["points"]
               if p["job"]["backend"] not in ("native", "tidehunter_nvme_rdma")]
near("historical competing window min ms", min(p["elapsed"] for p in _other_hist) * 1000, 33.0, 0.5)
near("historical competing window max ms", max(p["elapsed"] for p in _other_hist) * 1000, 527.0, 0.5)
near("historical competing inflight min", min(p["mean_inflight"] for p in _other_hist), 6.9, 0.05)
near("historical competing inflight max", max(p["mean_inflight"] for p in _other_hist), 15.8, 0.05)

assert len(hist_new["tidehunter_series"]) == 4
assert len([p for p in hist_new["points"] if p["new"]]) == 40
assert not hist_new["missing_new_cells"]
series_match = {
    'local_page_cache': ('native-twin', 'page_cache'),
    'local_group_barrier': ('native-twin', 'group_barrier'),
    'distributed_native': ('five-owner', 'native'),
    'distributed_synchronous': ('five-owner', 'synchronous'),
}
for p in hist_new["points"]:
    old_backend = (('native' if p["backend"].startswith('local')
                    else 'tidehunter_nvme_rdma') if p["backend"] in series_match
                   else p["backend"])
    old = [q for q in hist_old["points"] if q["job"]["backend"] == old_backend
           and q["operation"] == p["operation"] and q["size"] == p["size"]]
    assert len(old) == 1
    old = old[0]
    if p["backend"] in series_match:
        campaign, tier = series_match[p["backend"]]
        profile = "write-concurrent" if p["operation"] == "put" else "read-concurrent"
        cc = cells(campaign, tier, profile, p["size"])
        CHECKS += 2
        for metric, want in [("rate", fmean(c["rate"] for c in cc)),
                             ("p50", fmean(c["p50_us"] for c in cc))]:
            if abs(p[metric] - want) > 1e-6:
                FAILS.append(f"hist {p['backend']} {p['operation']} {p['size']} {metric}")
                print(f"FAIL hist {p['backend']} {p['operation']} {p['size']} {metric}")
            else:
                print(f"PASS hist {p['backend']} {p['operation']} {p['size']} {metric}")
        assert len(p["case_ids"]) == p["runs"]
    else:
        CHECKS += 2
        for metric in ("rate", "p50"):
            if abs(p[metric] - old[metric]) > 1e-9:
                FAILS.append(f"hist old {p['backend']} {p['operation']} {p['size']} {metric}")
            else:
                print(f"PASS hist old {p['backend']} {p['operation']} {p['size']} {metric}")

tex = (HERE.parent / "main.tex").read_text()
for needle in ["188840a0", "bench-75fce0a4830d4a5e", "57bcabf0",
               "bench-64c50a2044ae4b8c", "82c40918", "one run per cell",
               "mean of three runs", "93796870", "ANALYSIS-2026-11-30.md",
               "220--230k", "client\\_shards"]:
    CHECKS += 1
    if needle not in tex:
        FAILS.append(f"caption provenance missing: {needle}")
    else:
        print(f"PASS caption provenance {needle}")
import csv as _csv
with (HERE / "point-mapping.csv").open(newline="") as _handle:
    _mapping = list(_csv.DictReader(_handle))
CHECKS += 1
if len(_mapping) != 216:
    FAILS.append(f"point-mapping rows: {len(_mapping)}")
else:
    print("PASS point-mapping rows 216")
CHECKS += 2
if {c["cohort"] for c in new_cells["cells"]} != {"primary_rf1"}:
    FAILS.append("new-cell cohort")
else:
    print("PASS new-cell cohort primary_rf1")
if {c["concurrency"] for c in new_cells["cells"]} != {16}:
    FAILS.append("new-cell callers")
else:
    print("PASS new-cell callers 16")
other_stores = {p["backend"] for p in hist_new["points"]
                if p["backend"] not in series_match}
CHECKS += 1
if len(other_stores) != 7:
    FAILS.append(f"competing stores: {len(other_stores)}")
else:
    print("PASS seven competing stores")
CHECKS += 1
if sorted({p["size"] for p in cross_new["points"]["cross-writes"]}) != [512, 1024, 4096, 65536]:
    FAILS.append("cross-store sizes")
else:
    print("PASS cross-store sizes 512/1024/4096/65536")

for campaign, revision, fleet in [
        ("five-owner", "188840a0f15fcb3cab0e467a210bc3717008ced6", "bench-75fce0a4830d4a5e"),
        ("native-twin", "57bcabf0f22bcc8c9050ce7e41b63254d664b87a", "bench-64c50a2044ae4b8c")]:
    hit = [c for c in new_cells["campaigns"] if c["label"] == campaign]
    assert len(hit) == 1
    CHECKS += 3
    for label, got, want in [("revision", hit[0]["revision"], revision),
                             ("fleet", hit[0]["fleet_id"], fleet),
                             ("owners", hit[0]["storage_machines"], 5 if campaign == "five-owner" else 1)]:
        if got != want:
            FAILS.append(f"{campaign} {label}: {got} != {want}")
        else:
            print(f"PASS {campaign} {label}")
# ================= v5 additions (sections 13-18, 7 December 2026) =================
V5 = HERE / "v5-sources"


def v5text(name):
    return (V5 / name).read_text(encoding="utf-8", errors="replace")


def has(label, name, needle):
    global CHECKS
    CHECKS += 1
    if needle in v5text(name):
        print(f"PASS {label}")
    else:
        FAILS.append(f"{label}: {needle!r} not in {name}")
        print(f"FAIL {label}: {needle!r} not in {name}")


def numbered_rows(text, heading):
    after = text.split(heading, 1)[1]
    out = []
    for line in after.splitlines():
        if line.startswith("## ") and not line.startswith("###"):
            break
        out.append(line)
    return sum(1 for line in out if line.startswith("| ") and line[2:3].isdigit())


print("== v5 §13: single-writer pass cost ==")
has("13 DURABILITY_TIERS native page cache", "DURABILITY_TIERS.md",
    "copies into the mmap WAL (page cache)")
has("13 receipt wait 0.8->40.9", "ParallelPublish-design.md", "0.8 -> 40.9 us")
has("13 inline fallback 77-87%", "ParallelPublish-design.md", "77-87%")
has("13 actor ~21% busy ~3.7us/frame", "ParallelPublish-design.md",
    "~21% busy (~3.7 us/frame)")
has("13 lockprof hold/wait/contended", "LOCK-INVENTORY-2026-12-01.md",
    "hold 5.6 us, wait 10.7 us/acq, 48.8% contended, 10-11% of put latency")

print("== v5 §14: lock inventory ==")
has("14 slot.data 10 acq 8.9% 3.4us 2%", "LOCK-INVENTORY-2026-12-01.md",
    "10 acq/put, 8.9% contended, 3.4 us/put (2%)")
has("14 admission 0.2% of latency", "LOCK-INVENTORY-2026-12-01.md",
    "0.3 us/put (0.2% of latency)")
has("14 lanes inactive 16 KiB", "LOCK-INVENTORY-2026-12-01.md",
    "LANE_MIN_BYTES` 16 KiB")
CHECKS += 1
rows24 = numbered_rows(v5text("LOCK-INVENTORY-2026-12-01.md"),
                       "## fi13 refresh (2026-12-07)")
if rows24 == 24:
    print("PASS 14 fi13-refresh audit has 24 rows")
else:
    FAILS.append(f"14 audit rows: {rows24} != 24")
    print(f"FAIL 14 audit rows: {rows24}")

print("== v5 §15: ParallelPublish design ==")
has("15 expected gains c4/c8/c16", "ParallelPublish-design.md",
    "Expected c4 ~1.2-1.6x, c8 ~1.5-2.5x, c16 ~2-4x")
has("15 knob parallel_publication", "ParallelPublish-design.md",
    "parallel_publication")
CHECKS += 1
inv_rows = numbered_rows(v5text("ParallelPublish-design.md"),
                         "## 3. Invariant mapping")
if inv_rows == 13:
    print("PASS 15 thirteen invariants mapped")
else:
    FAILS.append(f"15 invariant rows: {inv_rows} != 13")
    print(f"FAIL 15 invariant rows: {inv_rows}")
has("15 arc-swap 1.7.1 direct dep", "LOCK-FREE-SURVEY-2026-12-02.md",
    "arc-swap 1.7.1")
has("15 one sealer one CPU queue", "LOCK-FREE-SURVEY-2026-12-02.md",
    "one sealer thread submits to one CPU-mapped io queue")

print("== v5 §16 host box ==")
has("16 host CachyOS dirty 256 MiB", "morning-report.md",
    "CachyOS vm.dirty_bytes=256 MiB")
has("16 host kernel v6.18", "NvmetReadErr-report.md", "kernel v6.18")
has("16 host ext4 on loop on btrfs", "AdoptStall-report.md",
    "ext4 on loop on btrfs")
has("16 host five owners one loop0", "DurableProgressStall-report.md",
    "all five owners")

print("== v5 §16.1-16.2: #255 and polled transport ==")
has("16.1 8/8 runs 49 retries 0 exhausted", "morning-report.md",
    "8/8 runs pass, up to 49 retries/run, 0 exhausted")
has("16.1 preadv2 repro", "NvmetReadErr-report.md", "preadv2(8192, RWF_NOWAIT)")
has("16.2 c1 read 19.5->16.4 floor 15.4", "morning-report.md",
    "c1 read 19.5 -> 16.4 us (floor 15.4)")
has("16.2 c16 read 113K->162K p99 740->243", "morning-report.md",
    "c16 read 113K -> 162K/s, p99 740 -> 243 us")
has("16.2 c1 write 39.7->35.2", "morning-report.md", "c1 write 39.7 -> 35.2 us")
has("16.2 c16 write 145->136", "morning-report.md", "c16 write 145 -> 136 us")

print("== v5 §16.3: concurrency ladder ==")
for needle in ["c1 20.9K/38.4/60.9", "c2 33.5K/40.1/81", "c4 51.8K/50/197-222",
               "c8 76.7K/75.3/206-213", "c16 70-77K/136.5/319-376",
               "c1 39.3K/16.4/24.8", "c2 72.4K/18.0/36", "c4 117K/22.5/61",
               "c8 150K/33.1/122", "c16 170K/52.7/275", "Knee c4-c8"]:
    has(f"16.3 ladder {needle.split()[0]}", "morning-report.md", needle)
has("16.3 ld-2 read c1 39252/16.4/24.8", "ladder-ld-2-REPORT.md",
    "39252 | 16.4 | 24.8")
has("16.3 ld-2 read c16 170466/52.7/275.4", "ladder-ld-2-REPORT.md",
    "170466 | 52.7 | 275.4")
has("16.3 ld-2 write c16 76976/135.8/319.0", "ladder-ld-2-REPORT.md",
    "76976 | 135.8 | 319.0")
has("16.3 ld-2 write CPU 59.2", "ladder-ld-2-REPORT.md", "| 59.2 |")
has("16.3 ld-1 write c16 70016/137.2/375.8", "ladder-ld-1-REPORT.md",
    "70016 | 137.2 | 375.8")
has("16.3 ld-1 write c8 76474/75.4/206.4", "ladder-ld-1-REPORT.md",
    "76474 | 75.4 | 206.4")
has("16.3 ld-1 write CPU 61.2", "ladder-ld-1-REPORT.md", "| 61.2 |")

print("== v5 §16.4: c1 write breakdown, rejected spin ==")
has("16.4 39=16.3+~23 stages", "morning-report.md",
    "39 us = wire 16.3 + software ~23 (hand-off 2.9, submit 3.4, "
    "publication 3.6 + 3.1, front 3.1)")
has("16.4 C1WritePath 39.1/16.27/18.8", "C1WritePath-design.md",
    "engine-internal p50 39.1 us; wire submit→complete 16.27 us "
    "(NVMe-oF 4 KiB QD1 floor 18.8 us); software ~23 us")
has("16.4 spin rejected numbers", "morning-report.md",
    "p50 38.44 -> 40.19 us, p99 60.9 -> 64.1 us, calls/s -5.7%, "
    "coordinator CPU +26%")
has("16.4 spin catches 12.7% at ~50us", "morning-report.md",
    "12.7% of commands at ~50 us inter-arrival")
near("16.4 c1 software share 39-16.3", 39 - 16.3, 22.7, 0.05)

print("== v5 §16.5: stalls ==")
has("16.5 nudge 113.7s", "AdoptStall-report.md", "113.7 s")
has("16.5 queue 79.8->133.4", "AdoptStall-report.md", "79.8 s → 133.4 s")
has("16.5 jbd2 blocked 122s", "morning-report.md", "blocked 122 s")
has("16.5 healthy barriers 0.43-1.68", "DurableProgressStall-report.md",
    "0.43-1.68 s")
has("16.5 14-79x amplification", "DurableProgressStall-report.md",
    "14-79x amplification")
has("16.5 FI12 8/8 FIXED8 3/4", "morning-report.md",
    "FI12 8/8 PASS, FIXED8 3/4 (1 FAIL)")
has("16.5 run6 1,465,536 succeeded", "handoff-ReadTail.md",
    "1,465,536 succeeded")

print("== v5 §16.6: prefault ==")
has("16.6 noprefault 72.6K/72.0K 362/364", "morning-report.md",
    "noprefault 72.6K/72.0K calls/s, p99 362/364 us; fi12 failed 2/2")
has("16.6 deferred native A/B", "morning-report.md",
    "native c16-64 74.3K/76.2K vs 74.4K/75.2K calls/s, p99 338-371 vs 331-345 us")
has("16.6 deferred sync A/B", "morning-report.md",
    "synchronous p50 1.691/1.705 ms vs 2.472/2.463 ms, ~5.5K vs ~4.0K calls/s")
has("16.6 original 2.49->1.69 +40%", "morning-report.md",
    "c16 sync p50 2.49 -> 1.69 ms, +40% calls/s")
has("16.6 opop arm p50s", "status-OwnerPopulate.md", "1703.4")
has("16.6 opop control p50s", "status-OwnerPopulate.md", "2503.3")
has("16.6 opop n=140000", "status-OwnerPopulate.md", "140000")
has("16.6 opop +40.5% target <=1800", "status-OwnerPopulate.md",
    "calls/s +40.5%")
has("16.6 opop target met", "status-OwnerPopulate.md", "<= 1800")

print("== v5 §16.7: owner memory ==")
has("16.7 c8 1.4-67K vs 74-77K", "morning-report.md",
    "c8 calls/s 1.4-67K vs 74-77K, p99 0.56-14 ms vs 213 us")
has("16.7 c16 p99 2.8-4.9 vs 332-355", "morning-report.md",
    "c16 p99 2.8-4.9 ms vs 332-355 us")
has("16.7 keep 900 MiB", "morning-report.md", "Keep 900 MiB")

print("== v5 §16.8: write grouping ==")
wg = "WriteGrouping-report.md"
has("16.8 final c4+3.4 c8+5.0 c16+10.9", wg,
    "c4 +3.4%, c8 +5.0%, c16 +10.9%, c1 flat")
has("16.8 rounds agree ~2%", wg, "agree within ~2%")
for cell in ["c1 | 20,878 → 20,886", "c2 | 33,171 → 33,842",
             "c4 | 50,102 → 51,998", "c8 | 75,701 → 78,864",
             "c16 | 76,135 → 83,672"]:
    has(f"16.8 iter1 {cell.split(' |')[0]}", wg, cell)
has("16.8 p50 -24.2%", wg, "-24.2%")
has("16.8 p99 -4.3%", wg, "-4.3%")
has("16.8 cpu +5.0/+2.8", wg, "+5.0 / +2.8%")
has("16.8 receipt c4 -73%", wg, "3.7 → 1.0 µs (-73%)")
has("16.8 receipt c8 -77%", wg, "12.8 → 3.0 µs (-77%)")
has("16.8 receipt c16 -87%", wg, "41.9 → 5.4 µs (-87%)")
has("16.8 members/frame 1.12-1.21", wg, "1.12-1.21")
has("16.8 a2r degraded", wg, "a2r c4 35,370 and c8 53,953")
has("16.8 b0b -22%", wg, "56,648 is -22% versus b0a (72,828)")
has("16.8 c1 restart effect", wg, "c1 budget0 19,394 ≈ a2r c1 19,729")
has("16.8 UNRESOLVED (7 Dec snapshot, superseded by wg-ab2)", wg, "UNRESOLVED")
has("16.8 base row", wg, "76,300 | 136.1 | 333.2 | 1994.3")
has("16.8 pack row", wg,
    "+11.4% calls/s (84,949), p99 -18% (272.9), p999 -51% (978.9)")
has("16.8 knob seal mode", wg, "leased_seal_mode")
has("16.8 knob combine budget", wg, "publication_combine_budget_us")
has("16.8 knob defer finalize", wg, "publication_defer_finalize")
near("16.8 iter1 c16 +9.9%", (83672 / 76135 - 1) * 100, 9.9, 0.05)
near("16.8 iter1 c4 +3.8%", (51998 / 50102 - 1) * 100, 3.8, 0.05)
near("16.8 iter1 c8 +4.2%", (78864 / 75701 - 1) * 100, 4.2, 0.05)
near("16.8 iter1 c1 +0.0%", (20886 / 20878 - 1) * 100, 0.0, 0.05)
near("16.8 pack +11.4%", (84949 / 76300 - 1) * 100, 11.4, 0.15)
near("16.8 p99 -18%", (272.9 / 333.2 - 1) * 100, -18, 0.5)
near("16.8 p999 -51%", (978.9 / 1994.3 - 1) * 100, -51, 0.5)
near("16.8 receipt c4 -73%", (1.0 / 3.7 - 1) * 100, -73, 0.5)
near("16.8 receipt c8 -77%", (3.0 / 12.8 - 1) * 100, -77, 0.5)
near("16.8 receipt c16 -87%", (5.4 / 41.9 - 1) * 100, -87, 0.5)
near("16.8 a2r c4 -29%", (35370 / 50102 - 1) * 100, -29, 0.5)
near("16.8 b0b -22%", (56648 / 72828 - 1) * 100, -22, 0.5)
near("16.8 c1 restart -7%", (19394 / 20878 - 1) * 100, -7, 0.5)

print("== v5 §16.9-16.10: generic core, kv-cache, InlineSubmit ==")
has("16.9 sui_write_gate kept", "handoff-GenericDb.md", "sui_write_gate")
has("16.9 rename distributed::db", "handoff-GenericDb.md", "distributed::db")
has("16.9 sui_profile", "handoff-GenericDb.md", "sui_profile()")
has("16.10 value classes", "handoff-KvCacheBench.md", "A = 4096 B, B = 65536 B")
has("16.10 97-99% reads", "handoff-KvCacheBench.md", "97–99% reads")
has("16.10 batch 2..=1024", "handoff-KvCacheBench.md", "batch_size(2..=1024)")
has("16.10 per-block amortized", "handoff-KvCacheBench.md",
    "per-block amortized latency")
has("16.10 checksum validated", "handoff-KvCacheBench.md", "checksum")
has("16.10 submit_mode", "InlineSubmit-report.md", "submit_mode: Worker | Caller")
has("16.10 MEASURE-PRIORITY 18:01 (7 Dec snapshot)", "InlineSubmit-report.md",
    "MEASURE-PRIORITY on since 18:01")
has("16.10 ship rule", "InlineSubmit-report.md",
    "faster than worker at c1 and c2, not slower at c4–c16")
has("16.10 verdict pending (7 Dec snapshot, superseded)", "InlineSubmit-report.md",
    "**PENDING**")

print("== v5 §17: published systems ==")
has("17 reflex local 78/90 11/17", "reflex-2017-excerpt.txt",
    "| Local (SPDK) | 78 | 90 | 11 | 17 |")
has("17 reflex IX 99/113 31/34", "reflex-2017-excerpt.txt",
    "| ReFlex (IX Client) | 99 | 113 | 31 | 34 |")
has("17 reflex 850K IOPS/core", "reflex-2017-excerpt.txt", "850K IOPS per core")
has("17 reflex +21us", "reflex-2017-excerpt.txt", "adding 21µs")
has("17 reflex 2ms SLO 90% 12 cores", "reflex-2017-excerpt.txt",
    "2ms latency SLO for 90% read")
has("17 i10 189/206 vs 105/119", "p11-papers-nvmeof-speed.md",
    "189us** vs RDMA **105us**, p99 **206 vs119us")
has("17 i10 4 cores 2.5x", "p11-papers-nvmeof-speed.md",
    "saturate read SSD using **4 cores**; nvme-tcp needs **2.5×**")
has("17 blk-switch 10-25x 5-10%", "p11-papers-nvmeof-speed.md",
    "10–25× p99** reduction vs Linux/i10, **5–10% throughput sacrifice")
has("17 blk-switch 118us", "blk-switch-osdi21-excerpt.txt", "118µs")
has("17 blk-switch 26Gbps", "blk-switch-osdi21-excerpt.txt", "26Gbps")
has("17 ntprof 14.3->127.0", "ntprof-excerpt.txt", "from 14.3 µs to 127.0 µs")
has("17 ntprof 92.2%", "ntprof-excerpt.txt", "92.2%")
has("17 ntprof throughput/latency", "ntprof-excerpt.txt",
    "from 252.4 MB/s to 284.9 MB/s")
has("17 leed latencies", "leed-excerpt.txt", "116.5")
has("17 leed per Joule", "leed-excerpt.txt", "4.2×/3.8×")
has("17 scalio abstract only", "PARALLEL_LEASED_WRITES_RESEARCH_2026-11-14.md",
    "Only the abstract-level description was read")
has("17 mflashkv remote 65.6/82.4", "KVCompare-report.md",
    "remote single read 65.6/82.4 µs")
has("17 mflashkv local 32.3/37.1", "KVCompare-report.md",
    "local fio QD1 32.3/37.1 µs")
has("17 mflashkv batch 137.0/155.7", "KVCompare-report.md", "137.0/155.7 µs")
has("17 mflashkv 2.14/block", "KVCompare-report.md", "2.14 µs per block")
has("17 mflashkv 28.2 MIOPS", "KVCompare-report.md", "28.2 MIOPS")
has("17 mflashkv no remote CPU", "KVCompare-report.md",
    "No remote CPU on the data path")
near("17 reflex read overhead 99-78", 99 - 78, 21, 0.01)
near("17 reflex write overhead 31-11", 31 - 11, 20, 0.01)
near("17 reflex per-op CPU 1e6/850K", 1e6 / 850e3, 1.2, 0.05)
near("17 mflashkv overhead 65.6-32.3", 65.6 - 32.3, 33.3, 0.01)
near("17 i10 overhead 189-105", 189 - 105, 84, 0.01)
near("17 ntprof queue growth 127.0-14.3", 127.0 - 14.3, 112.7, 0.01)
near("17 mflashkv batch 137.0/64", 137.0 / 64, 2.14, 0.005)
near("17 ours floor overhead 16.4-15.4", 16.4 - 15.4, 1.0, 0.01)
has("17 blk-switch isolated context", "blk-switch-osdi21-excerpt.txt", "isolated")
has("17 blk-switch i10 baseline", "p11-papers-nvmeof-speed.md",
    "Linux baseline uses **i10**")
has("4 native cross-key order", "PER-OWNER-VISIBILITY-DESIGN-2026-12-02.md",
    "Batch insert order")
has("16.7 pw0-pw0 report copy holds cell data", "ownermem-pw0-pw0-ow-900a1.md",
    "72171")

print("== v5 §18: plan status ==")
has("18 MEASURE-PRIORITY 18:01 (7 Dec snapshot)", "InlineSubmit-report.md", "18:01")
has("18 kv protocol arms", "KV_COMPARISON_PROTOCOL.md", "BlobDB")
has("18 kv protocol TiKV FDB", "KV_COMPARISON_PROTOCOL.md", "FoundationDB")
has("18 os change host note", "morning-report.md",
    "the desktop OS will change before the GCP run")
has("18 gcp dirty writeback risk", "morning-report.md",
    "large owner RAM -> watch dirty writeback")

print("== v5 update 8 Dec 2026: 16.6 prefault final ==")
pf = "PrefaultFix-report.md"
has("16.6 PF regression 75K->13-43K", pf, "75K to 13-43K calls/s,")
has("16.6 PF regression p99", pf, "p99 335us to 4.3-5.0ms")
has("16.6 PF head 1e6139ff", pf, "head 1e6139ff")
has("16.6 PF subject", pf, "Prefault owner WAL maps only for synchronous owners")
has("16.6 PF fi13 commit 3b8be6fb", pf,
    "3b8be6fb9178376d70ae72d17ca641eb4b977506")
has("16.6 PF flake comment", pf, "pull/256#issuecomment-7496831547")
has("16.6 PF native never receives", pf,
    "A native-tier owner never receives `PrefaultOwnerMaps`")
has("16.6 PF MADV_POPULATE_READ", pf, "MADV_POPULATE_READ")
has("16.6 PF attach_frontier", pf, "attach_frontier")

print("== v5 update 8 Dec 2026: 16.8 wg-ab2 final ==")
wgf = "WriteGrouping-report-final.md"
has("16.8 wg2 complete fail=0", wgf,
    "WG-AB2 COMPLETE (01:57, fail=0; all six invocations rc=0, all dmesg checks 0)")
has("16.8 wg2 calls/s triples", wgf,
    "c1 19,670|20,311|20,022; c2 31,957|32,239|32,238; c4 46,366|44,708|47,776; "
    "c8 68,083|72,426|58,597; c16 76,670|72,610|82,397; mixed 24,435|23,140|23,963")
has("16.8 wg2 d2 clean", wgf,
    "d2 ran CLEAN (host settle load1=1.39; d2 c16 76,670 ≈ pre-reboot stock a1 c16 76,135)")
has("16.8 wg2 spin c4/c16 wins", wgf,
    "the spin wins c4 (-6.4% throughput, budget0 p99 +26.7%) and c16 (-11.9% throughput, "
    "budget0 p999 4,630 vs cand20 1,934); budget0 wins c8 (+23.6% throughput, p999 -82.7%)")
has("16.8 wg2 c8 p999 regression", wgf,
    "c8 spin tail regression is real and reproducible: cand20 c8 p999 = 9,730 (c20-1) and "
    "10,181 (c20-2), an hour apart under different loads, vs budget0 c8 p999 = 1,742/1,700")
has("16.8 wg2 decision defaults", wgf,
    "PR #261 ships with defaults UNCHANGED (all three knobs off: adaptive seal, budget 0, "
    "defer false)")
has("16.8 wg2 spin not recommended", wgf, "the spin is NOT recommended")
has("16.8 wg2 roughly neutral", wgf,
    "budget0-vs-default is roughly neutral (c8 +6.4%, c4/c16 -3.6% to -5.3%; c16 p999 +128% "
    "but the default arm is single-round so its p999 is noisy)")
has("16.8 wg2 PR comment", wgf, "pull/261#issuecomment-7501491325")
has("16.8 wg2 fi14 defaults off", wgf, "fi14 carries the code with defaults off")
near("16.8 wg2 budget0 c8 +6.4%", (72426 / 68083 - 1) * 100, 6.4, 0.05)
near("16.8 wg2 budget0 c4 -3.6%", (44708 / 46366 - 1) * 100, -3.6, 0.05)
near("16.8 wg2 budget0 c16 -5.3%", (72610 / 76670 - 1) * 100, -5.3, 0.05)
near("16.8 wg2 cand20 c8 p999 ratio", 9730 / 1742, 5.6, 0.05)
near("16.8 wg2 d2 c16 vs a1 +0.7%", (76670 / 76135 - 1) * 100, 0.7, 0.05)

print("== v5 update 8 Dec 2026: 16.10 InlineSubmit final ==")
isf = "InlineSubmit-report-final.md"
has("16.10 IS verdict DO NOT SHIP", isf, "**Verdict: DO NOT SHIP.**")
has("16.10 IS 960 wrong values", isf, "| `errors_or_wrong_values` | **960** |")
has("16.10 IS errors_total 0", isf, "| `errors_total` | 0 |")
has("16.10 IS enters 274178", isf, "write_enters_total=274178")
has("16.10 IS frames 4169", isf, "leased_frames_total=4169")
has("16.10 IS 65.8 enters/frame", isf, "65.8 enters per leased frame")
has("16.10 IS fi13 frames 1253427", isf, "leased_frames_total=1253427")
has("16.10 IS unpushed no PR", isf, "unpushed, no PR")
has("16.10 IS branch dde27a8ea5", isf, "dde27a8ea5")
has("16.10 IS out of fi14", isf, "Out of fi14")
has("16.10 IS token write.rs:1100", isf, "write.rs:1100")
has("16.10 IS mutex write.rs:1106", isf, "write.rs:1106")
has("16.10 IS spin loop", isf, "inline_submit.rs:495-514")
has("16.10 IS worker block", isf, "worker.rs:211")
has("16.10 IS chk6 602 passed", isf, "602 passed")
near("16.10 IS enters/frame 65.8", 274178 / 4169, 65.8, 0.05)
near("16.10 IS ~300x fewer frames", 1253427 / 4169, 300.6, 1.0)

print("== v5 update 8 Dec 2026: 16.11 parallel publication A/B ==")
pt = "ParallelTracker-report.md"
has("16.11 first c1 0.987 fail", pt,
    "| write-c1-64 | 20614 | 19897 | 19632 | **0.987** | 0.952 | SLOWER-FAIL (borderline) |")
has("16.11 first c16 1.167/1.297", pt,
    "| write-c16-64 | 70480 | 78319 | 91386 | **1.167** | **1.297** | FASTER |")
has("16.11 c1 CPU +47%", pt, "coordinator CPU is **+47% consistently**")
has("16.11 CPU 74.6-75.1 vs 50.5-51.5", pt, "74.6-75.1µs/call vs 50.5-51.5")
has("16.11 conf c1 0.996/0.952/0.961/0.952", pt,
    "| write-c1-64 | 0.996 | 0.952 | 0.961 | **0.952** | OK |")
has("16.11 conf c4 1.065", pt,
    "| write-c4-64 | 1.065 | 0.907 | 0.843 | 0.887 | FASTER |")
has("16.11 conf c16 1.218/0.744", pt,
    "| write-c16-64 | **1.218** | **0.744** | 0.900 | 0.864 | FASTER |")
has("16.11 conf mixed 1.016", pt,
    "| point-mixed-c1 | 1.016 | 0.961 | 0.969 | 0.978 | report-only |")
has("16.11 ship rule holds", pt, "SHIP-RULE HOLDS")
has("16.11 batching 32/pass", pt, "32 publishes per tracker pass = K exactly")
has("16.11 samples 1.4M/43752", pt,
    "parallel_publish_one_samples` = 1,400,000 vs `parallel_tracker_lag_samples")
has("16.11 K=128/4=32", pt, "max_pending_batches 128 / 4 = 32")
has("16.11 wake fix e207fc590e", pt, "e207fc590e")
has("16.11 PR #262", pt, "PR #262")
has("16.11 65536 cell 1.4M puts", pt, "failed its results gate: 1.4M measurement puts")
has("16.11 65536 not regression", pt,
    "parallel-publish regression; December precedent exists")
has("16.11 FINALIZED gating", pt, "FINALIZED gates reuse behind the")
has("16.11 tracker-only complete_resolve", pt, "The tracker is the only caller of")
has("16.11 pinned acks 8", pt, "the pinned-tracker test acks 8 writes")
has("16.11 ack waits slot.done", pt, "the write ack waits on `slot.done`")
has("16.11 c1 p50 38.66 vs 38.55", pt, "38.66 vs 38.55")
has("16.11 gate runs flag on", pt, "runs with `parallel_publication=true`")
has("16.11 first 10/10 dmesg", pt, "10/10 dmesg checks 0")
has("16.11 conf 4/4 dmesg", pt, "4/4 dmesg checks 0")
has("16.11 32 runs ok", pt, "all 32 runs ok")
has("16.11 c16 min>max", pt,
    "c16: +21.8% throughput (parallel min 89985 > default max 83692), p50")
has("16.11 publish_one 3.95-12.2", pt, "publish_one 3.95-12.2µs")
has("16.11 fi14 commits", pt, "5f1192d5 + 0f1fe79d")
near("16.11 samples ratio = 32", 1400000 / 43752, 32.0, 0.01)
near("16.11 c16 thr +21.8%", (1.218 - 1) * 100, 21.8, 0.05)
near("16.11 c16 p50 -25.6%", (0.744 - 1) * 100, -25.6, 0.05)
near("16.11 c1 cpu -4.8%", (0.952 - 1) * 100, -4.8, 0.05)
near("16.11 c4 thr +6.5%", (1.065 - 1) * 100, 6.5, 0.05)
mr = "morning-report.md"
has("16.11 mr first A/B ladder", mr,
    "par/budget0 throughput c1 0.987 (within noise), c2 1.027, c4 1.069, c8 1.093, "
    "c16 1.167; c16 p50 -23%; par/stock c16 1.297")
has("16.11 mr c1 CPU +47%", mr,
    "c1 coordinator CPU +47% (74.6-75.1 vs 50.5-51.5 us/call)")
has("16.11 mr 65536 dropped", mr,
    "c16-65536 write cell dropped: fails on stock too (100 x 10 s outcome deadline "
    "misses), separate issue")
has("16.11 mr confirmed line", mr,
    "Lock removal confirmed (e207fc59: tracker wakes batched at capacity/4; PR #262): "
    "par/budget0 c1 thr 0.996, p50 0.952, p99 0.961, CPU 0.952 (was +47%); c4 thr 1.065; "
    "c16 thr 1.218, p50 0.744")
has("16.11 mr fi14 carries", mr,
    "fi14 carries it (5f1192d5 + 0f1fe79d), config parallel_publication default off, "
    "gate runs it on")

print("== v5 update 8 Dec 2026: 16.12 fi14 checks ==")
fb = "fi14b-latest.log"
CHECKS += 1
clippy_ok = v5text(fb).count("== rc=0 : fi14 clippy")
if clippy_ok == 4:
    print("PASS 16.12 fi14 clippy 4/4")
else:
    FAILS.append(f"16.12 fi14 clippy: {clippy_ok} != 4")
    print(f"FAIL 16.12 fi14 clippy: {clippy_ok}")
has("16.12 tcp 503", fb, "503 passed; 0 failed; 5 ignored")
has("16.12 durability 33", fb,
    "33 passed; 0 failed; 0 ignored; 0 measured; 2419 filtered out")
has("16.12 storage 227", fb,
    "227 passed; 0 failed; 1 ignored; 0 measured; 2224 filtered out")
has("16.12 wal 52", fb,
    "52 passed; 0 failed; 1 ignored; 0 measured; 2399 filtered out")
has("16.12 copy_durable 11", fb,
    "11 passed; 0 failed; 0 ignored; 0 measured; 2441 filtered out")
has("16.12 remote_db 620/1", fb,
    "620 passed; 1 failed; 14 ignored; 0 measured; 1817 filtered out")
has("16.12 failing test name", fb,
    "a_corrupt_member_frame_fails_the_whole_reduced_batch")
has("16.12 poisoned reopen", fb,
    "log control authority is poisoned; reopen required")
has("16.12 skip flag", fb,
    "--skip k_inline_reads_share_one_lane_without_the_worker")
rc = "rep-corrupt.log"
has("16.12 rep fi14 10/10", rc, "fi14 10 rc=0")
has("16.12 rep fi13 10/10", rc, "fi13 10 rc=0")
has("16.12 rep done", rc, "REP-DONE")
CHECKS += 1
rc0 = v5text(rc).count("rc=0")
if rc0 == 20:
    print("PASS 16.12 rep-corrupt 20 rc=0 runs")
else:
    FAILS.append(f"16.12 rep-corrupt rc=0 count: {rc0} != 20")
    print(f"FAIL 16.12 rep-corrupt rc=0 count: {rc0}")
rs = "rep-corrupt.sh"
has("16.12 rep same test pinned", rs,
    "T=distributed::remote_db::reduced_key_batch_tests::"
    "a_corrupt_member_frame_fails_the_whole_reduced_batch")

print("== v5 update 8 Dec 2026: §18 PreGcpGate ==")
pg = "PreGcpGate-report.md"
has("18 PG fi14 commit", pg, "wave3/fixes-integration14 @ 0f1fe79d")
has("18 PG composition prefault", pg, "deferred prefault fix 24ee66ba")
has("18 PG composition comment", pg, "comment fix 265a504d")
has("18 PG arm-fi14 sha", pg,
    "b1e643a69bdd49baa426916681fe3aaab7e986b81a53777ec738c3b4da864abf")
has("18 PG arm-fi13 sha", pg,
    "7f1baf75c25d82e77c861f15f99f03a2935becd17483671a2205c7e4494c6a10")
has("18 PG sui builds done", pg, "PREGCP-SUI-BUILDS-DONE 2026-12-08T12:48:01+01:00")
has("18 PG running", pg, "Status: RUNNING")
has("18 PG verdict pending", pg, "## Overall verdict\n\nPENDING.")
has("18 PG run results pending", pg, "Run results PENDING.")
has("18 PG gate A 11 cells", pg, "ABBA x2, 11 cells")
has("18 PG pass rule", pg, "fi14 not slower than fi13 beyond noise")
has("18 PG owner scaling", pg, "Owner scaling (fi14, owners 2 vs 5)")
has("18 PG stall interrupt", pg, "Stall capture (fi14, interrupt transport)")
has("18 PG sui 4 runs", pg, "Runs: 4, ABBA (FI13, FI14, FI14, FI13)")
has("18 PG fold ok", pg, "FOLD_OK BINDING_OK")

print("== v5 update 8 Dec 2026: 16.12 flag-on suites (partial) ==")
pfs = "ParallelFlagSuites-report.md"
has("16.12 PFS switch env var", pfs, "TH_TEST_PARALLEL_PUBLICATION")
has("16.12 PFS production default untouched", pfs,
    "Production defaults are untouched")
has("16.12 PFS ON remote_db 514/107", pfs, "514 passed, **107 failed**, 14 ignored")
has("16.12 PFS OFF remote_db 620/1", pfs, "620 passed, 1 failed, 14 ignored")
has("16.12 PFS ON copy_durable 3/8", pfs, "3 passed, **8 failed**")
has("16.12 PFS OFF copy_durable 11/0", pfs, "11 passed, 0 failed")
has("16.12 PFS durability both arms", pfs, "33 passed, 0 failed")
has("16.12 PFS tcp both arms", pfs, "503 passed, 0 failed, 5 ignored")
has("16.12 PFS wal both arms", pfs, "52 passed, 0 failed, 1 ignored")
has("16.12 PFS clippy both arms", pfs, "all 4 configs rc=0 in both arms")
has("16.12 PFS disjoint sets", pfs, "failure sets are disjoint")
has("16.12 PFS flag-on-only = bug", pfs,
    "every one is a flag-on-only failure = parallel-publication bug")
has("16.12 PFS root cause commit", pfs,
    "Batch the publication tracker wakes behind a cursor backlog")
has("16.12 PFS wake_k fixtures 16", pfs,
    "wake_k = max(max_pending_batches/4, 1)")
has("16.12 PFS cold-consumer wakes fire once", pfs,
    "the cold-consumer wakes added by the same commit fire exactly once, before parking")
has("16.12 PFS wait_through never wakes tracker", pfs,
    "nudges owner pollers but never wakes the tracker")
has("16.12 PFS stall signature prefix", pfs,
    "published prefix wait deadline expired")
has("16.12 PFS stall signature cut", pfs,
    "durable cut did not cover sequence N within 120s")
has("16.12 PFS triage TBD", pfs, "Per-test determinism tallies: TBD (completion pending)")
has("16.12 PFS fix direction", pfs, "re-fire the cold-consumer wake on each park iteration")
has("16.12 PFS PR 266", pfs, "pull/266")
has("16.12 PFS branch f6e48dcb", pfs, "f6e48dcb")
has("16.12 PFS base 9d083c72", pfs, "9d083c72")
near("16.12 PFS ON remote_db pass rate", 514 / (514 + 107) * 100, 82.8, 0.5)
near("16.12 PFS ON copy_durable pass rate", 3 / (3 + 8) * 100, 27.3, 0.5)

print("== v5 update 8 Dec 2026: 16.11 remaining needles ==")
has("16.11 arm caveat", pt, "arm-pp-78c was built from the tree")
has("16.11 budget0 c1 spread", pt, "19539-20468")
has("16.11 parallel c1 spread", pt, "19386-19914")
has("16.11 first c16 p50 0.770", pt, "c16 p50 **0.770**, p99 0.956")
has("16.11 first c1 latency tie", pt, "c1 p50 0.997, p99 0.994")
has("16.11 65536 100 outcomes", pt, "100 error/wrong-value outcomes")
has("16.11 65536 89 GB", pt, "89 GB written")
has("16.11 tracker lag range", pt, "tracker lag 0.01-19.4")
has("16.11 parallel arm env", pt, "TH_LAB_PARALLEL_PUBLICATION=true")
has("16.11 conf 4/4 rc=0 first attempt", pt, "4/4 invocations rc=0 first attempt")
has("16.11 first 10/10 invocations", pt, "10/10 invocations")
has("16.10 IS frame merge cite", isf, "inline_submit.rs:431-444")

print("== v5 update 8 Dec 2026 (late): PreGcpGate known-bug notice and Gate A partial ==")
has("18 PG known-bug notice", pg, "Known-bug notice")
has("18 PG known-bug signature", pg, "published prefix wait deadline")
has("18 PG gate rerun directive", pg, "gate A needs a rerun on the fixed")
has("18 PG gate A remaining pending", pg, "Remaining invocations PENDING.")
print("== v5 update 8 Dec 2026 (late): PFS batched triage protocol ==")
has("16.12 PFS batched triage protocol", pfs, "batched invocations of the failure set")

print(f"\n{CHECKS} checks, {len(FAILS)} failures")
if FAILS:
    for item in FAILS:
        print("FAIL:", item)
    sys.exit(1)
print("ALL VALUES MATCH THE COPIED INPUTS")
