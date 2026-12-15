#!/usr/bin/env python3
"""Extract the fair-campaign tables of record into CSVs.

Inputs (already copied into evidence/):
  evidence/RESULTS.md             final fair-campaign report, 2026-12-13
  evidence/campaign-b-report.md   campaign B final report, 2026-12-11

Every output row records the 1-based source line. The script never edits the
reports. It parses markdown tables by header signature and fails loudly when a
table or row is missing.
"""
import csv
import hashlib
import json
import os
import re
import shutil
from pathlib import Path

HERE = Path(__file__).resolve().parent
EVIDENCE = HERE / 'evidence'
DATA = HERE / 'data'
DATA.mkdir(exist_ok=True)

FAIR = EVIDENCE / 'RESULTS.md'
CB = EVIDENCE / 'campaign-b-report.md'


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def lines_of(path):
    return path.read_text(encoding='utf-8').splitlines()


def find_table(lines, tokens, start=0):
    """Return (line_no, header, rows) of the first table whose header holds all tokens."""
    for i in range(start, len(lines)):
        text = lines[i].strip()
        if not text.startswith('|') or not all(t in text for t in tokens):
            continue
        if i + 1 >= len(lines) or not re.fullmatch(r'\|[\s:|-]+\|', lines[i + 1].strip()):
            continue
        header = [c.strip() for c in text.strip('|').split('|')]
        rows = []
        j = i + 2
        while j < len(lines) and lines[j].strip().startswith('|'):
            rows.append((j + 1, [c.strip() for c in lines[j].strip().strip('|').split('|')]))
            j += 1
        return i + 1, header, rows
    raise SystemExit(f'missing table: {tokens}')


def number(text):
    t = text.replace(',', '').replace('\u2212', '-').replace('*', '')
    m = re.search(r'-?\d+(?:\.\d+)?', t)
    if not m:
        raise SystemExit(f'not a number: {text!r}')
    return float(m.group())


def integer(text):
    return int(round(number(text)))


def write(name, header, rows):
    path = DATA / name
    for row in rows:
        if len(row) != len(header) + 1:
            raise SystemExit('%s: row has %d fields, header wants %d'
                             % (name, len(row), len(header) + 1))
    with path.open('w', newline='') as handle:
        out = csv.writer(handle)
        out.writerow(['source_line'] + header)
        out.writerows(rows)
    return path


# ---------------------------------------------------------------- fair report

fair = lines_of(FAIR)

# Windows summary.
line, header, rows = find_table(fair, ['| Window | Arm | Owners | Cells | Spend USD | Status |'])
win = []
totals = {}
for ln, c in rows:
    if c[0] == 'total':
        totals = {
            'cells_total': integer(c[1].split('/')[0]),
            'native_cells': integer(re.search(r'(\d+) native', c[3]).group(1)),
            'distributed_cells': integer(re.search(r'(\d+) distributed', c[3]).group(1)),
        }
        continue
    assert c[0].isdigit(), c
    win.append([ln, integer(c[0]), c[1], integer(c[2]), c[3]])
write('windows.csv', ['window', 'arm', 'owners', 'cells'], win)
text = '\n'.join(fair)
totals['results_sha256'] = digest(FAIR)
totals['results_lines'] = len(fair)

# Campaign constants that the prose quotes verbatim.
constants = {
    'per_cgroup_gib': 16.0 if 'MemoryMax=17179869184' in text else None,
    'placement_max_distance': 1 if 'max_distance=1' in text else None,
    'q1_operations_per_cell': 1_000_000 if '1,000,000 operations' in text else None,
    'one_repetition_per_cell': 'One repetition per cell' in text,
    'nearest_rank': 'exact nearest-rank' in text,
}

# Q1 native against distributed: rate and latency.
line, header, rows = find_table(fair, ['native o1 ops/s', 'native/dist o5'])
q1 = []
for ln, c in rows:
    q1.append([ln, integer(c[0]), c[1], c[2]] + [number(x) for x in c[3:]])
write('q1-rate.csv', ['b', 'workload', 'n', 'nat_o1', 'nat_o2', 'nat_o5',
                      'dist_o1', 'dist_o2', 'dist_o5', 'ratio_o1', 'ratio_o2', 'ratio_o5'], q1)

line, header, rows = find_table(fair, ['native o1 p50', 'dist o5 p99'])
q1l = []
for ln, c in rows:
    q1l.append([ln, integer(c[0]), c[1], c[2]] + [number(x) for x in c[3:]])
write('q1-latency.csv', ['b', 'workload', 'n', 'nat_o1_p50', 'nat_o2_p50', 'nat_o5_p50',
                         'dist_o1_p50', 'dist_o2_p50', 'dist_o5_p50',
                         'nat_o1_p99', 'nat_o2_p99', 'nat_o5_p99',
                         'dist_o1_p99', 'dist_o2_p99', 'dist_o5_p99'], q1l)

# Q2 read ladder and put ladder.
line, header, rows = find_table(fair, ['| offered/s | native arm | native ok/s |'])
q2 = []
for ln, c in rows:
    q2.append([ln, integer(c[0]), c[1], number(c[2]), number(c[3]), number(c[4]),
               c[5], number(c[6]), number(c[7]), number(c[8]), integer(c[9]), integer(c[10])])
write('q2-read.csv', ['offered', 'native_arm', 'native_ok', 'native_api_p99',
                      'native_resp_p99', 'dist_window', 'dist_ok', 'dist_api_p99',
                      'dist_resp_p99', 'native_rej', 'dist_rej'], q2)

line, header, rows = find_table(fair, ['| offered/s | native ok/s | native rej |'])
q2p = []
for ln, c in rows:
    q2p.append([ln, integer(c[0]), number(c[1]), integer(c[2]), number(c[3]),
                number(c[4]), number(c[5]), integer(c[6]), number(c[7]), number(c[8]), number(c[9])])
write('q2-put.csv', ['offered', 'native_ok', 'native_rej', 'native_api_p99',
                     'native_resp_p99', 'w1_ok', 'w1_rej', 'w1_api_p99', 'w1_resp_p99',
                     'ratio'], q2p)

# Q5 batch shape.
line, header, rows = find_table(fair, ['| batch | c | native batches/s |'])
q5 = []
for ln, c in rows:
    q5.append([ln, integer(c[0]), integer(c[1]), number(c[2]), number(c[3]), number(c[4]),
               number(c[5]), number(c[6]), number(c[7]), number(c[8])])
write('q5.csv', ['batch', 'c', 'native_batches_s', 'w1_batches_s', 'ratio',
                 'native_api_p50', 'w1_api_p50', 'native_cpu', 'w1_cpu'], q5)

# Q6 replay.
line, header, rows = find_table(fair, ['| depth | arm | window | native ops/s |'])
q6 = []
for ln, c in rows:
    q6.append([ln, integer(c[0]), c[1], c[2]] + [number(x) for x in c[3:]])
write('q6.csv', ['depth', 'native_arm', 'dist_window', 'nat_ops', 'dist_ops', 'ratio',
                 'nat_commits', 'dist_commits', 'nat_commit_p50', 'dist_commit_p50',
                 'nat_commit_p99', 'dist_commit_p99', 'nat_get_p50', 'dist_get_p50',
                 'nat_get_p99', 'dist_get_p99', 'nat_get_resp_p99', 'dist_get_resp_p99',
                 'nat_cpu', 'dist_cpu', 'nat_peak_gib', 'dist_peak_gib'], q6)

# Pack on/off, all rows of the window-1 table. The report no longer prints
# values/frame: `leased_seal_samples` is recorded twice per packed frame, so the
# column was removed from the source table (PACK.md section 3.1).
line, header, rows = find_table(fair, ['| cell | arm | API p99 | resp p99 | frames | batches/frame |'])
pack = []
for ln, c in rows:
    pack.append([ln, c[0], c[1], number(c[2]), number(c[3]), integer(c[4]),
                 number(c[5]), number(c[6]), number(c[7]), number(c[8]),
                 integer(c[9]), number(c[10]), c[11], number(c[11]),
                 c[12], number(c[12]), number(c[13])])
write('pack.csv', ['cell', 'arm', 'api_p99', 'resp_p99', 'frames',
                   'batches_per_frame', 'padding_pct', 'frame_amp', 'lease_amp',
                   'overlapped', 'overlap_pct', 'device_writes_raw', 'device_gib',
                   'accepted_raw', 'accepted_mib', 'device_per_accepted'], pack)

# Owner scaling: Q1 service cost, memory, Q2, Q6, pack.
line, header, rows = find_table(fair, ['| B | workload | n | W1 ops/s | W2 ops/s | W3 ops/s |'])
owe = []
for ln, c in rows:
    owe.append([ln, integer(c[0]), c[1], c[2]] + [number(x) for x in c[3:]])
write('owner-q1.csv', ['b', 'workload', 'n', 'w1', 'w2', 'w3', 'w2_w1', 'w3_w1',
                       'w1_p50', 'w2_p50', 'w3_p50', 'w1_p99', 'w2_p99', 'w3_p99',
                       'w1_p999', 'w2_p999', 'w3_p999'], owe)

line, header, rows = find_table(fair, ['| window | owners | 64 B-1 KiB peak GiB |'])
mem = []
for ln, c in rows:
    low, high = c[2].split('-')
    dlow, dhigh = c[3].split('-')
    low8, high8 = c[4].split('-')
    mem.append([ln, c[0], integer(c[1]), low, high, dlow, dhigh, low8, high8])
write('owner-memory.csv', ['window', 'owners', 'peak_low_gib', 'peak_high_gib',
                           'dev_low', 'dev_high', 'peak8_low_gib', 'peak8_high_gib'], mem)

line, header, rows = find_table(fair, ['| offered/s | W1 ok/s | W2 ok/s | W3 ok/s |'])
oq2 = []
for ln, c in rows:
    oq2.append([ln, integer(c[0])] + [number(x) if i not in (1, 2, 3) else number(x)
                                      for i, x in enumerate(c[1:])])
write('owner-q2.csv', ['offered', 'w1_ok', 'w2_ok', 'w3_ok', 'w2_w1', 'w3_w1',
                       'w1_resp_p99', 'w2_resp_p99', 'w3_resp_p99',
                       'w1_rej', 'w2_rej', 'w3_rej'], oq2)

line, header, rows = find_table(fair, ['| depth | W1 ops/s | W2 ops/s | W3 ops/s |'])
oq6 = []
for ln, c in rows:
    oq6.append([ln, c[0]] + [number(x) for x in c[1:]])
write('owner-q6.csv', ['depth', 'w1', 'w2', 'w3', 'w2_w1', 'w3_w1',
                       'w1_commit_p50', 'w2_commit_p50', 'w3_commit_p50',
                       'w1_get_p50', 'w2_get_p50', 'w3_get_p50'], oq6)

line, header, rows = find_table(fair, ['| B | window | off device writes |'])
ops = []
for ln, c in rows:
    ops.append([ln, integer(c[0]), c[1], c[2], number(c[2]), c[3], number(c[3]),
                number(c[4]), number(c[5]), number(c[6]), number(c[7])])
write('owner-pack.csv', ['b', 'window', 'off_writes_raw', 'off_gib', 'pack_writes_raw',
                         'pack_gib', 'off_lease', 'pack_lease', 'off_p99', 'pack_p99'], ops)

line, header, rows = find_table(fair, ['| window | value B | dataset keys |'])
pre = []
for ln, c in rows:
    pre.append([ln, c[0], integer(c[1]), integer(c[2]), number(c[3]), integer(c[4]),
                integer(c[5]), number(c[6]), number(c[7]), number(c[8])])
write('preload.csv', ['window', 'value_b', 'keys', 'leased_gib', 'frames',
                      'frame_bytes', 'payload_gib', 'owner_peak_gib', 'api_p99'], pre)

# ------------------------------------- diag1 and the reduced window (R1b)
# Both follow "Findings by question". diag1 is one repetition; R1b has three
# repetitions per cell and prints the mean with the min-max range in brackets.
# Every composite cell ("a / b / c", "a-b", "mean [low, high]") is parsed here;
# the source table stays the single record of the value.


def bracket(text):
    """Parse 'mean [low, high]' into three floats."""
    nums = [float(x) for x in re.findall(r'-?\d+(?:\.\d+)?', text.replace(',', ''))]
    if len(nums) != 3:
        raise SystemExit(f'not a bracketed triple: {text!r}')
    return nums


def slash(text):
    """Parse 'a / b / c' into its numbers."""
    return [float(x) for x in re.findall(r'-?\d+(?:\.\d+)?', text.replace(',', ''))]


def span(text):
    """Parse 'a-b' into (low, high); '-' stays empty."""
    text = text.strip()
    if text in ('-', ''):
        return ('', '')
    if '-' not in text:
        value = number(text)
        return (value, value)
    low, high = text.split('-', 1)
    return (number(low), number(high))


def triple(text):
    """Parse 'a / b / c' positionally; '-' stays empty."""
    parts = [x.strip() for x in text.split('/')]
    if len(parts) != 3:
        raise SystemExit(f'not a slash triple: {text!r}')
    return [(number(x) if x not in ('-', '') else '') for x in parts]


line, header, rows = find_table(fair, ['| Cell | Int. calls/s | Poll4 calls/s | Rate '])
poll1 = []
for ln, c in rows:
    poll1.append([ln, c[0]] + [number(x) for x in c[1:]])
write('gcp-poll-diag1.csv', ['cell', 'int_rate', 'poll_rate', 'delta_pct',
                            'int_p50', 'poll_p50', 'int_p99', 'poll_p99'], poll1)

line, header, rows = find_table(fair, ['| Cell | Arm | Calls/s mean [min, max] | p50 µs | p99 µs | p999 µs |'])
poll3 = []
for ln, c in rows:
    mean, low, high = bracket(c[2])
    poll3.append([ln, c[0].replace('`', ''), c[1].replace('`', ''),
                  mean, low, high, number(c[3]), number(c[4]), number(c[5])])
write('gcp-poll-3r.csv', ['cell', 'arm', 'rate_mean', 'rate_min', 'rate_max',
                          'p50', 'p99', 'p999'], poll3)

line, header, rows = find_table(fair, ['| Arm | Successes | Rejects | Realized/s |'])
q2d = []
for ln, c in rows:
    q2d.append([ln, c[0], integer(c[1]), integer(c[2])] + [number(x) for x in c[3:]])
write('gcp-q2-8shard.csv', ['arm', 'successes', 'rejects', 'realized',
                            'p50', 'p99', 'resp_p99', 'inflight'], q2d)

line, header, rows = find_table(fair, ['| Arm | Batches/s | Keys/s | p50 µs | p99 µs | Mean in flight |'])
q5d = []
for ln, c in rows:
    q5d.append([ln, c[0]] + [number(x) for x in c[1:]])
write('gcp-q5b-c16.csv', ['arm', 'batches_s', 'keys_s', 'p50', 'p99', 'inflight'], q5d)

line, header, rows = find_table(fair, ['| Backend | Total calls/s | Get p50 µs |'])
q6d = []
for ln, c in rows:
    q6d.append([ln, c[0]] + [number(x) for x in c[1:]])
write('gcp-q6-concurrent.csv', ['backend', 'total_calls_s', 'get_p50', 'get_p99',
                                'commit_p50', 'commit_p99', 'inflight'], q6d)

line, header, rows = find_table(fair, ['| Arm | Calls/s mean [min, max] | p50 µs | p99 µs | p999 µs | Mean in flight |'])
pub = []
for ln, c in rows:
    mean, low, high = bracket(c[1])
    pub.append([ln, c[0].replace('`', ''), mean, low, high,
                number(c[2]), number(c[3]), number(c[4]), number(c[5])])
write('gcp-pub.csv', ['arm', 'rate_mean', 'rate_min', 'rate_max',
                      'p50', 'p99', 'p999', 'inflight'], pub)

line, header, rows = find_table(fair, ['| Arm | Calls/s mean [min, max] | p50 µs | p99 µs | Mean in flight |'])
spin = []
for ln, c in rows:
    mean, low, high = bracket(c[1])
    spin.append([ln, c[0].replace('`', ''), mean, low, high,
                 number(c[2]), number(c[3]), number(c[4])])
write('gcp-spin.csv', ['arm', 'rate_mean', 'rate_min', 'rate_max',
                       'p50', 'p99', 'inflight'], spin)

line, header, rows = find_table(fair, ['| Cell | Offered/s | Rejects | Realized/s mean [min, max] |'])
q2r = []
for ln, c in rows:
    mean, low, high = bracket(c[3])
    q2r.append([ln, c[0], integer(c[1]), integer(c[2]), mean, low, high]
               + [number(x) for x in c[4:]])
write('gcp-q2-3r.csv', ['cell', 'offered', 'rejects', 'realized_mean',
                        'realized_min', 'realized_max', 'inflight', 'p50', 'p99',
                        'resp_p99'], q2r)

line, header, rows = find_table(fair, ['| Cell | Batches/s mean [min, max] | Keys/s |'])
q5r = []
for ln, c in rows:
    mean, low, high = bracket(c[1])
    q5r.append([ln, c[0], mean, low, high] + [number(x) for x in c[2:]])
write('gcp-q5-3r.csv', ['cell', 'batches_mean', 'batches_min', 'batches_max',
                        'keys_s', 'p50', 'p99', 'inflight'], q5r)

line, header, rows = find_table(fair, ['| Cell | Total calls/s mean [min, max] | s |'])
q6r = []
for ln, c in rows:
    mean, low, high = bracket(c[1])
    q6r.append([ln, c[0], mean, low, high] + [number(x) for x in c[2:]])
write('gcp-q6-3r.csv', ['cell', 'calls_mean', 'calls_min', 'calls_max',
                        'seconds', 'get_p50', 'get_p99', 'commit_p50',
                        'commit_p99', 'inflight'], q6r)

line, header, rows = find_table(fair, ['| Pattern | Mode | QD | IOPS r0 / r1 / r2 |'])
floors = []
for ln, c in rows:
    iops = slash(c[3])
    p50 = slash(c[4])
    floors.append([ln, c[0], c[1], integer(c[2])] + iops + p50)
write('gcp-floors.csv', ['pattern', 'mode', 'qd', 'iops_r0', 'iops_r1', 'iops_r2',
                         'p50_r0', 'p50_r1', 'p50_r2'], floors)

line, header, rows = find_table(fair, ['| Mode | Rep | Host interval mean / p50 / p99'])
trace = []
for ln, c in rows:
    trace.append([ln, c[0], c[1]] + slash(c[2]) + slash(c[3]))
write('gcp-trace.csv', ['mode', 'rep', 'host_mean', 'host_p50', 'host_p99',
                        'target_mean', 'target_p50', 'target_p99'], trace)

# The same values, as the CPU-per-operation column of SPIN-AB.md.
spin_text = lines_of(EVIDENCE / 'SPIN-AB.md')
line, header, rows = find_table(spin_text, ['| Arm | Calls/s | p50 / p99 us | CPU/op us |'])
spinc = []
for ln, c in rows:
    rate = bracket(c[1])
    lat = slash(c[2])
    cpu = bracket(c[3])
    spinc.append([ln, c[0].replace('`', '')] + rate + lat + cpu)
write('gcp-spin-cpu.csv', ['arm', 'rate_mean', 'rate_min', 'rate_max',
                           'p50', 'p99', 'cpu_mean', 'cpu_min', 'cpu_max'], spinc)

# ------------------------------------------------ parallel regime

line, header, rows = find_table(fair, ['| Window | Unit | Fleet | Hosts | Cells | Spend USD |'])
parwin = []
parwin_totals = {}
for ln, c in rows:
    if c[0] == 'total':
        parwin_totals = {'par_cases': integer(c[4])}
        continue
    parwin.append([ln, c[0], c[1].replace('`', ''), c[2].replace('`', ''),
                   integer(c[3]), integer(c[4])])
write('par-windows.csv', ['window', 'unit', 'fleet', 'hosts', 'cells'], parwin)
status = [x for x in fair if 'four windows measured, 20 cases, 69 paper rows' in x]
match = re.search(r'(\d+) cases, (\d+) paper rows and (\d+) replay', status[0])
parwin_totals.update(par_cases_status=integer(match.group(1)),
                     par_paper_rows=integer(match.group(2)),
                     par_replay_cells=integer(match.group(3)))
totals.update(parwin_totals)

line, header, rows = find_table(fair, ['| Point | dist 1+5 ops/s | native -16 ops/s | native -48 ops/s |'])
parsum = []
for ln, c in rows:
    # Columns: point, dist, nat16, nat48, dist/-16, dist/$, dist/-48, dist/$.
    parsum.append([ln, c[0], number(c[1]), number(c[2]), number(c[3]),
                   number(c[4]), number(c[6])])
write('par-summary.csv', ['point', 'dist', 'nat16', 'nat48', 'dist_16',
                          'dist_48'], parsum)

line, header, rows = find_table(fair, ['| Backend | Size | Entries (fill-rate) |'])
parfill = []
for ln, c in rows:
    parfill.append([ln, c[0], c[1], integer(c[2]), number(c[3]), number(c[4]),
                    integer(c[5]), number(c[6])])
write('par-fill.csv', ['backend', 'size', 'entries', 'value_gb', 'fill_seconds',
                       'fill_entries_s', 'fill_cpu'], parfill)

line, header, rows = find_table(fair, ['| Backend | Size | Read rows s |'])
paropen = []
for ln, c in rows:
    read_low, read_high = span(c[2])
    mix = triple(c[3])
    writes = triple(c[4])
    case_mean, case_max = slash(c[5])
    paropen.append([ln, c[0], c[1], read_low, read_high]
                   + mix + writes + [case_mean, case_max])
write('par-reopen.csv', ['backend', 'size', 'read_low', 'read_high',
                         'mix_c1', 'mix_c16', 'mix_c64', 'write_c1', 'write_c16',
                         'write_c64', 'case_mean', 'case_max'], paropen)

line, header, rows = find_table(fair, ['| workload | c | dist ops/s | dist per host | dist per USD-h |'])
parload = []
for ln, c in rows:
    # Columns: workload, c, dist, dist_host, dist_usdh, nat16, nat16_usdh,
    # nat48, nat48_usdh. Keep the four rate columns.
    vals = [number(x) for x in c[2:]]
    parload.append([ln, c[0], integer(c[1]), vals[0], vals[1], vals[3], vals[5]])
write('par-load-1k.csv', ['workload', 'c', 'dist', 'dist_host', 'nat16',
                          'nat48'], parload)

line, header, rows = find_table(fair, ['| workload | c | dist ops/s | dist per host | dist per USD-h |'],
                                start=line + 1)
parload = []
for ln, c in rows:
    vals = [number(x) for x in c[2:]]
    parload.append([ln, c[0], integer(c[1]), vals[0], vals[1], vals[3], vals[5]])
write('par-load-64k.csv', ['workload', 'c', 'dist', 'dist_host', 'nat16',
                           'nat48'], parload)

line, header, rows = find_table(fair, ['| workload | c | dist p50 | p99 | p999 |'])
parlat = []
for ln, c in rows:
    parlat.append([ln, c[0], integer(c[1])] + [number(x) for x in c[2:]])
write('par-lat-1k.csv', ['workload', 'c', 'dist_p50', 'dist_p99', 'dist_p999',
                         'dist_es', 'dist_cpu', 'n16_p50', 'n16_p99', 'n16_p999',
                         'n16_es', 'n16_cpu', 'n48_p50', 'n48_p99', 'n48_p999',
                         'n48_es', 'n48_cpu'], parlat)

line, header, rows = find_table(fair, ['| workload | c | dist p50 | p99 | p999 |'], start=line + 1)
parlat = []
for ln, c in rows:
    parlat.append([ln, c[0], integer(c[1])] + [number(x) for x in c[2:]])
write('par-lat-64k.csv', ['workload', 'c', 'dist_p50', 'dist_p99', 'dist_p999',
                          'dist_es', 'dist_cpu', 'n16_p50', 'n16_p99', 'n16_p999',
                          'n16_es', 'n16_cpu', 'n48_p50', 'n48_p99', 'n48_p999',
                          'n48_es', 'n48_cpu'], parlat)

line, header, rows = find_table(fair, ['| workload | c | dist ops/s | -16 ops/s | -48 ops/s |'])
parcross = []
for ln, c in rows:
    parcross.append([ln, c[0], integer(c[1])] + [number(x) for x in c[2:-1]])
write('par-cross.csv', ['workload', 'c', 'dist', 'nat16', 'nat48', 'dist_16',
                        'dist_48', 'dist_host_16'], parcross)

line, header, rows = find_table(fair, ['| Case | read c1 | read c16 | read c64 |'])
parhit, pardev = [], []
for ln, c in rows:
    cells = c[1:]
    if any('/' in x for x in cells):
        split = [x.split('/') for x in cells]
        for target, index, tag in ((parhit, 0, ': field'), (pardev, 1, ': device')):
            label = c[0].replace(': field / device', tag)
            target.append([ln, label] + [number(x[index]) for x in split])
        continue
    target = pardev if c[0].endswith('device/requested') else parhit
    target.append([ln, c[0]] + [number(x) for x in cells])
write('par-hit.csv', ['case', 'read_c1', 'read_c16', 'read_c64', 'read_c256',
                      'mix_c16'], parhit)
write('par-hit-device.csv', ['case', 'read_c1', 'read_c16', 'read_c64',
                             'read_c256', 'mix_c16'], pardev)

# The 1 KiB footprint sentences are prose, not a table; parse them strictly so
# the brief can quote the realised layout, the cache cap and both miss rates.
joined = ' '.join(' '.join(fair).split())
gaps = ' '.join(' '.join(lines_of(EVIDENCE / 'GAPS.md')).split())
foot_line = [i for i, x in enumerate(fair, 1)
             if 'Each owner wrote 237.4-238.0 GB' in x][0]
mb = re.search(r'rounds every frame up to ([\d,]+) B', joined)
m = re.search(r'Each owner wrote ([\d.]+)-([\d.]+) GB of device bytes .*? '
              r'for ([\d.]+) GB of values .*?: ([\d.]+)-([\d.]+)x, or '
              r'([\d.]+) KiB per value', joined)
mc = re.search(r'The 64 KiB control wrote ([\d.]+) GB for ([\d.]+) GB '
               r'\(([\d.]+)x\)', joined)
mcap = re.search(r'Against the same ([\d.]+) GB cap, (\d+)% of the '
                 r'([\d.]+) GB fits, so a uniform random read misses '
                 r'([\d.]+); the device ratio at 4 KiB per miss gives '
                 r'([\d.]+)', joined)
m64 = re.search(r'Each owner holds ([\d.]+) GB of values \(([\d.]+) GB / 5\) '
                r'against an ([\d.]+) GB cap', joined)
mn = re.search(r'device writes are ([\d.]+)x at -16 \(([\d.]+) GB\) and '
               r'([\d.]+)x at -48 \(([\d.]+) GB\)', gaps)
assert mb and m and mc and mcap and m64 and mn, 'footprint sentence changed'
write('par-footprint.csv',
      ['block_b', 'devwrite_lo', 'devwrite_hi', 'values_gb', 'write_ratio_lo',
       'write_ratio_hi', 'kib_per_value', 'ctrl_dev_gb', 'ctrl_values_gb',
       'ctrl_ratio', 'owner_cap_gb', 'fits_pct', 'owner_total_gb', 'cap_miss',
       'device_miss', 'values64_per_owner_gb', 'data64_gb', 'nat16_ratio',
       'nat16_gb', 'nat48_ratio', 'nat48_gb'],
      [[foot_line, integer(mb.group(1)), number(m.group(1)), number(m.group(2)),
        number(m.group(3)), number(m.group(4)), number(m.group(5)),
        number(m.group(6)), number(mc.group(1)), number(mc.group(2)),
        number(mc.group(3)), number(mcap.group(1)), integer(mcap.group(2)),
        number(mcap.group(3)), number(mcap.group(4)), number(mcap.group(5)),
        number(m64.group(1)), number(m64.group(2)), number(mn.group(1)),
        number(mn.group(2)), number(mn.group(3)), number(mn.group(4))]])

line, header, rows = find_table(fair, ['| Backend | Depth | Callers | Calls/s |'])
parrep = []
for ln, c in rows:
    get = slash(c[8])
    commit = slash(c[9])
    parrep.append([ln, c[0], integer(c[1]), integer(c[2])]
                  + [number(x) for x in c[3:8]] + get + commit)
write('par-replay.csv', ['backend', 'depth', 'callers', 'calls_s', 'keys_s',
                         'mib_s', 'inflight', 'elapsed', 'get_p50', 'get_p99',
                         'commit_p50', 'commit_p99'], parrep)

line, header, rows = find_table(fair, ['| Backend | Point | Throughput (reps 1/2/3) |'])
parspread = []
for ln, c in rows:
    parspread.append([ln, c[0], c[1], number(c[3]), number(c[4])])
write('par-spread.csv', ['backend', 'point', 'mean', 'spread_pct'], parspread)

# ------------------------------------- cross-store comparison and diag1 cells
STORE_CONTRACTS = {
    'valkey_tcp': ('TCP, AOF always', ['appendonly=yes', 'appendfsync=always']),
    'valkey_rdma': ('RDMA, AOF always', ['appendonly=yes', 'appendfsync=always']),
    'garnet': ('AOF commit wait', ['AOF commit', 'aof-commit-wait=yes']),
    'kvrocks': ('RocksDB WAL sync', ['RocksDB WAL', 'write_options.sync=yes']),
    'cassandra': ('CQL Quorum, fsync unverified', ['Quorum', 'commitlog fsync policy']),
    'tikv': ('RawKV, fsync unverified', ['RawKV', 'not independently verified']),
    'foundationdb': ('Txn commit, fsync unverified', ['FDB', 'physical device fsync po']),
}


def csv_rows_with_lines(path):
    with path.open(newline='') as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            yield reader.line_num, row


matched = json.loads((EVIDENCE /
                      'gcp-kv-comparison-2026-11-03-matched-1kib-summary.json').read_text())
profiles = {'read-concurrent': 'read', 'write-concurrent': 'put',
            'read-many32': 'get_many'}
x1k = []
for index, row in enumerate(matched, 1):
    store = row['backend']
    if store not in STORE_CONTRACTS:
        continue
    profile = profiles.get(row['profile'])
    if profile is None:
        continue
    x1k.append([index, store, profile, row['p50_us'], row['p99_us'],
                row['calls_per_second'], STORE_CONTRACTS[store][0]])
assert len(x1k) == 7 * 3, len(x1k)
write('cross-1kib.csv', ['store', 'profile', 'p50_us', 'p99_us',
                         'calls_per_second', 'contract'], x1k)

pop = list(csv_rows_with_lines(EVIDENCE / 'brief-2026-11-10-populations.csv'))
xc1 = []
pop64 = {}
for ln, row in pop:
    store = row['label']
    if store not in STORE_CONTRACTS:
        continue
    ack = row['acknowledgement']
    contract, tokens = STORE_CONTRACTS[store]
    if ack:
        for token in tokens:
            if token.lower() not in ack.lower():
                raise SystemExit('%s acknowledgement lacks %r: %s' % (store, token, ack))
    if (row['cohort'] == 'primary_rf1' and row['outcome'] == 'success'
            and row['value_bytes'] == '1024' and row['concurrency'] == '1'
            and row['profile'] == 'point-mixed'
            and row['operation'] in ('read', 'put')):
        assert ack, (store, row['case_id'])
        xc1.append([ln, store, row['operation'], row['api_p50_us'],
                    row['api_p99_us'], row['median_runs'], contract, ack])
    if (row['cohort'] == 'primary_rf1' and row['outcome'] == 'success'
            and row['value_bytes'] == '65536' and row['concurrency'] == '16'
            and row['profile'] == 'write-concurrent' and row['operation'] == 'put'):
        pop64[store] = (row['api_p50_us'], row['median_runs'])
assert len(xc1) == 7 * 2, len(xc1)
assert len(pop64) == 7, len(pop64)
write('cross-c1.csv', ['store', 'operation', 'p50_us', 'p99_us',
                       'runs', 'contract', 'acknowledgement'], xc1)

x64 = []
for ln, row in csv_rows_with_lines(EVIDENCE / 'brief-2026-11-10-per-node-64k.csv'):
    store = row['label']
    if store not in STORE_CONTRACTS:
        continue
    p50, runs = pop64[store]
    if abs(float(row['p50_us']) - float(p50)) > 1e-6:
        raise SystemExit('64 KiB p50 mismatch for %s' % store)
    x64.append([ln, store, row['p50_us'], row['mean_us'], row['c1_mixed_p50_us'],
                runs, STORE_CONTRACTS[store][0]])
assert len(x64) == 7, len(x64)
write('cross-64k.csv', ['store', 'p50_us', 'mean_us',
                        'c1_mixed_p50_us', 'runs', 'contract'], x64)

xdiag = []
for ln, row in csv_rows_with_lines(EVIDENCE / 'diag1-r1-comparison.csv'):
    if row.get('status') != 'completed' or row.get('outcome') != 'success':
        continue
    if row.get('cohort') != 'q1' or row.get('value_bytes') != '1024':
        continue
    case = row['case_id']
    if '-q1-diag-poll-' not in case:
        continue
    op = row['operation']
    conc = row['concurrency']
    if op == 'get_many' and conc == '16':
        cell = 'get_many_c16'
    elif op in ('read', 'put') and conc in ('1', '16'):
        cell = op + '_c' + conc
    else:
        continue
    mode = 'polled' if 'poll4' in case else 'interrupt'
    assert row['keys'] == '4194304', row['keys']
    xdiag.append([ln, cell, mode, op, row['value_bytes'], conc, row['keys'],
                  row['api_p50_us'], row['api_p99_us'],
                  row['case_success_calls_per_second'], row['ack_contract'],
                  row['durability_tier']])
assert len(xdiag) == 10, len(xdiag)
write('cross-diag1.csv', ['cell', 'mode', 'operation',
                          'value_bytes', 'concurrency', 'keys', 'p50_us', 'p99_us',
                          'calls_per_second', 'ack_contract', 'durability_tier'],
      xdiag)

line, header, rows = find_table(
    fair, ['| Cell | Dist. calls/s | Native calls/s | Native/dist |'])
native_cells = {'read 1 KiB c1': 'read_c1', 'put 1 KiB c1': 'put_c1',
                'read 1 KiB c16': 'read_c16', 'put 1 KiB c16': 'put_c16',
                'get_many-32 c16': 'get_many_c16'}
xnative = []
for ln, c in rows:
    if c[0] not in native_cells:
        continue
    xnative.append([ln, native_cells[c[0]], number(c[1]), number(c[2]),
                    number(c[3]), number(c[4]), number(c[5]), number(c[6]),
                    number(c[7])])
assert len(xnative) == 5, len(xnative)
for row in xnative:
    match = [r for r in xdiag if r[1] == row[1] and r[2] == 'interrupt']
    assert len(match) == 1, (row[1], len(match))
    if abs(float(match[0][7]) - row[5]) > 1e-6 or abs(float(match[0][8]) - row[7]) > 1e-6:
        raise SystemExit('diag1 interrupt cell mismatch: %s' % row[1])
write('cross-native.csv', ['cell', 'dist_calls_s', 'native_calls_s',
                           'ratio', 'dist_p50', 'native_p50', 'dist_p99',
                           'native_p99'], xnative)

# Campaign B is not used in this report.

# Deliverables of the pack and gap analyses, copied for traceability.
for name, source in (
        ('evidence/PACK.md', EVIDENCE / 'PACK.md'),
        ('evidence/pack-pairs.csv', EVIDENCE / 'pack-pairs.csv')):
    assert source.exists(), source
shutil.copy2(EVIDENCE / 'pack-pairs.csv', DATA / 'pack-pairs.csv')

# Gap decomposition from the measured counters (evidence/gap-decomposition.csv).
with (EVIDENCE / 'gap-decomposition.csv').open(newline='') as handle:
    gap = list(csv.DictReader(handle))
with (DATA / 'gap-decomposition.csv').open('w', newline='') as handle:
    fields = list(gap[0].keys()) + ['engine_us', 'client_us']
    out = csv.DictWriter(handle, fieldnames=fields)
    out.writeheader()
    for row in gap:
        api = float(row['api_mean'])
        row['engine_us'] = '' if not row['cq_us'] else '%.2f' % (api - float(row['cq_us']))
        row['client_us'] = '' if not row['wall_us'] else '%.2f' % (float(row['wall_us']) - api)
        out.writerow(row)

# perftest floors (evidence/perftest-1024.txt).
perf = (EVIDENCE / 'perftest-1024.txt').read_text().splitlines()
floors = []
for index, line in enumerate(perf, 1):
    if line.startswith('#'):
        continue
    name, nums = line.split(' ', 1)
    v = nums.split()
    floors.append([index, name, float(v[4]), float(v[7]), float(v[8])])
write('floors.csv', ['metric', 'typical_us', 'p99_us', 'p999_us'], floors)

# Pack rehearsal (64 B, three fill/close/reopen cycles) and the 1 KiB five-owner fill.
life = json.loads((EVIDENCE / 'pack-rehearsal-lifecycle.json').read_text())
dig = json.loads((EVIDENCE / 'pack-rehearsal-digest.json').read_text())
log_lines = (EVIDENCE / 'CAMPAIGN-LOG.md').read_text().splitlines()
head_line, m = None, None
for idx, line in enumerate(log_lines, 1):
    m = re.search(r'owner device \+([\d.]+) GB for ([\d.]+) MB of values over the three', line)
    if m:
        head_line = idx
        break
if head_line is None:
    raise SystemExit('pack rehearsal headline not found in CAMPAIGN-LOG.md')
joined = '\n'.join(log_lines[head_line - 1:head_line + 4])
m_ratio = re.search(r'=[ ]*\*\*([\d.]+) owner-SSD bytes per value byte\*\*', joined)
m_coord = re.search(r'coordinator device \+([\d.]+) GB = ([\d.]+) B/B', joined)
m_reads = re.search(r'owner device reads (\d+)', joined)
m_cache = re.search(r'Cached` ([\d,]+) [^ ]+ ([\d,]+) kB', joined)
if not all((m_ratio, m_coord, m_reads, m_cache)):
    raise SystemExit('pack rehearsal headline fields incomplete')
cycles = life['cycles']
write('pack-rehearsal.csv', [
    'cycles', 'fill_first', 'fill_last', 'elapsed_first',
    'elapsed_last', 'reopen_first', 'reopen_last', 'digest_equal',
    'owner_device_gb', 'values_mb', 'owner_bpb', 'coord_device_gb',
    'coord_bpb', 'owner_reads', 'owner_cached_start_kb',
    'owner_cached_end_kb'], [[
        head_line, len(cycles), cycles[0]['ops_per_second'],
        cycles[-1]['ops_per_second'], cycles[0]['elapsed_seconds'],
        cycles[-1]['elapsed_seconds'], cycles[0]['reopen_seconds'],
        cycles[-1]['reopen_seconds'],
        int(dig['dist_sha256'] == dig['native_sha256']),
        float(m.group(1)), float(m.group(2)), float(m_ratio.group(1)),
        float(m_coord.group(1)), float(m_coord.group(2)),
        int(m_reads.group(1)), int(m_cache.group(1).replace(',', '')),
        int(m_cache.group(2).replace(',', ''))]])
# Native 4 KiB and 16 KiB pack-off rows from the final native pack window.
native_pack = []
with (EVIDENCE / 'pack-native-comparison.csv').open(newline='') as handle:
    for ln, row in enumerate(csv.DictReader(handle), 2):
        native_pack.append([
            ln, row['case_id'], int(row['value_size']), row['workload'],
            int(row['callers']), float(row['ops_per_second']),
            float(row['p50_micros']), float(row['p99_micros']),
            float(row['p999_micros']), float(row['reopen_seconds']),
            float(row['fill_ops_per_second']),
            float(row['owner_hit_ratio']) if row['owner_hit_ratio'] else '',
            float(row['owner_footprint_bytes_per_value_byte'])
            if row['owner_footprint_bytes_per_value_byte'] else '',
            int(row['owner_cache_residency_bytes'])
            if row['owner_cache_residency_bytes'] else '',
            'reviewed' if row['value_size'] == '4096' else 'extra'])
write('pack-native.csv', [
    'case_id', 'value_size', 'workload', 'callers', 'ops_per_second',
    'p50_us', 'p99_us', 'p999_us', 'reopen_s', 'fill_ops_per_second',
    'owner_hit_ratio', 'owner_footprint_bpb', 'owner_cache_bytes', 'plan'],
    native_pack)

# Completed distributed 1 KiB pack rows with coordinator cache on and off.
dist_pack = []
with (EVIDENCE / 'pack-dist-comparison.csv').open(newline='') as handle:
    for ln, row in enumerate(csv.DictReader(handle), 2):
        hosts = int(row['hosts'])
        residency = int(row['owner_cache_residency_bytes'])
        dist_pack.append([
            ln, row['case_id'], int(row['value_size']), row['workload'],
            int(row['callers']), hosts, float(row['ops_per_second']),
            float(row['per_host_ops_per_second']),
            float(row['p50_micros']), float(row['p99_micros']),
            float(row['p999_micros']), float(row['reopen_seconds']),
            float(row['fill_ops_per_second']),
            float(row['owner_hit_ratio']) if row['owner_hit_ratio'] else '',
            float(row['owner_footprint_bytes_per_value_byte'])
            if row['owner_footprint_bytes_per_value_byte'] else '',
            float(row['owner_cache_served_bytes'])
            if row['owner_cache_served_bytes'] else '',
            residency,
            residency / (hosts - 1) / 1e9,
            int(row['coordinator_cache_bytes'])
            if row['coordinator_cache_bytes'] else ''])
write('pack-dist.csv', [
    'case_id', 'value_size', 'workload', 'callers', 'hosts', 'ops_per_second',
    'per_host_ops_per_second', 'p50_us', 'p99_us', 'p999_us', 'reopen_s',
    'fill_ops_per_second', 'owner_hit_ratio', 'owner_footprint_bpb',
    'owner_cache_served_bytes', 'owner_cache_residency_bytes',
    'owner_residency_per_owner_gb', 'coordinator_cache_bytes'], dist_pack)

# ------------------------------------------------------- packed-wide round
# Six case results (three value sizes for the packed five-owner fleet and
# three for the one-host native twin) and the two comparison CSVs.  Every row
# is read from the raw case result; the comparison CSV supplies hosts and the
# per-case identity; the matrix supplies the key count.
packed_rows = []
packed_inputs = {}
for arm, tag in (('dist', 'dist'), ('native', 'native')):
    comp = list(csv.DictReader(
        (EVIDENCE / ('pack-wide-%s-comparison.csv' % arm)).open(newline='')))
    comp_by_case = {}
    for row in comp:
        comp_by_case.setdefault(row['case_id'], row)
    matrix = json.loads(
        (EVIDENCE / ('pack-wide-%s-matrix.json' % arm)).read_text())
    keys_by_case = {job['case_id']: int(job['keys']) for job in matrix['jobs']}
    for size in (1024, 4096, 16384):
        name = 'evidence/pack-wide-%s-%d-result.json' % (arm, size)
        packed_inputs[name] = {'sha256': digest(EVIDENCE / os.path.basename(name))}
        res = json.loads((EVIDENCE / os.path.basename(name)).read_text())
        case_id = res['case_id']
        if case_id not in keys_by_case or case_id not in comp_by_case:
            raise SystemExit('packed-wide case missing from matrix/comparison: ' + case_id)
        entries = keys_by_case[case_id]
        hosts = int(comp_by_case[case_id]['hosts'])
        fill_rate = float(res['fill']['ops_per_second'])
        fill_elapsed = float(res['fill']['elapsed_seconds'])
        reopen_case = float(res['reopen_seconds'])
        packing = 'pack' if arm == 'dist' else 'off'
        for idx, ph in enumerate(res['phases'], 1):
            wl = ph['workload']
            callers = int(ph['callers'])
            expected_name = '%s-c%d' % (wl['kind'], callers)
            if wl['name'] != expected_name:
                raise SystemExit('unexpected packed-wide workload name: %s' % wl['name'])
            lat = ph['latency_micros']
            residency = (int(ph['owner_cache_residency_bytes'])
                         if ph['owner_cache_residency_bytes'] is not None else '')
            residency_owner = (residency / (hosts - 1) / 1e9
                               if residency != '' and hosts > 1 else '')
            packed_rows.append([
                idx, case_id, arm, packing, size, wl['name'], callers,
                float(ph['ops_per_second']), float(ph['mean_latency_micros']),
                float(lat['p50']), float(lat['p99']), float(lat['p99.9']),
                float(ph['owner_hit_ratio']) if ph['owner_hit_ratio'] is not None else '',
                float(ph['owner_footprint_bytes_per_value_byte'])
                if ph['owner_footprint_bytes_per_value_byte'] is not None else '',
                residency, residency_owner,
                int(ph['coordinator_cache_bytes'])
                if ph['coordinator_cache_bytes'] is not None else '',
                reopen_case, float(ph['reopen_seconds']), fill_rate, fill_elapsed,
                entries, entries * size / 1e9, hosts,
                float(ph['ops_per_second']) / hosts, idx, name,
            ])
write('packed-wide.csv', [
    'case_id', 'backend', 'packing', 'value_size', 'workload', 'callers',
    'ops_per_second', 'mean_latency_us', 'p50_us', 'p99_us', 'p999_us',
    'owner_hit_ratio', 'owner_footprint_bpb', 'owner_cache_residency_bytes',
    'owner_residency_per_owner_gb', 'coordinator_cache_bytes',
    'reopen_case_s', 'reopen_phase_s', 'fill_ops_per_second', 'fill_elapsed_s',
    'entries', 'dataset_gb', 'hosts', 'per_host_ops_per_second',
    'phase_index', 'source_file'], packed_rows)

# Matched distributed/native pairs for the packed-wide round.
pw_index = {}
for row in packed_rows:
    # source_line, case_id, backend, packing, value_size, workload, callers,
    # ops, mean, p50, p99, p999, hit, footprint, residency, residency_owner,
    # coord_cache, reopen_case, reopen_phase, fill_rate, fill_elapsed, entries,
    # dataset_gb, hosts, per_host, phase_index, source_file
    key = (row[4], row[5], row[6])
    pw_index.setdefault(key, {})[row[2]] = row
pairs = []
for key in sorted(pw_index, key=lambda k: (k[0], k[1], k[2])):
    d = pw_index[key].get('dist')
    n = pw_index[key].get('native')
    if not d or not n:
        raise SystemExit('packed-wide pair incomplete: %r' % (key,))
    pairs.append([
        d[25], key[0], key[1], key[2],
        d[7], n[7], d[7] / n[7],
        d[8], n[8], d[9], n[9], d[10], n[10], d[12], n[12],
        d[13], n[13], d[15], n[15],
        d[17], n[17], d[19], n[19], d[21], d[22],
    ])
write('packed-wide-pairs.csv', [
    'value_size', 'workload', 'callers',
    'dist_ops_per_second', 'nat_ops_per_second', 'ratio',
    'dist_mean_us', 'nat_mean_us', 'dist_p50_us', 'nat_p50_us',
    'dist_p99_us', 'nat_p99_us', 'dist_hit', 'nat_hit',
    'dist_footprint_bpb', 'nat_footprint_bpb',
    'dist_residency_gb', 'nat_residency_gb',
    'dist_reopen_s', 'nat_reopen_s', 'dist_fill_ops',
    'nat_fill_ops', 'entries', 'dataset_gb'], pairs)

# Q5 leased-window occupancy facts from GAPS.md (lines 405 and 443-445).
gaps_lines = lines_of(EVIDENCE / 'GAPS.md')
window_facts = []
for i, line in enumerate(gaps_lines, 1):
    if line.startswith('| dist c16 |') and '10,900.1' in line:
        cells = [c.strip() for c in line.strip('|').split('|')]
        window_facts.append(('q5_b32_c16_callers', 16, i))
        window_facts.append(('q5_b32_c16_batches_s', number(cells[1]), i))
        window_facts.append(('q5_b32_c16_api_mean_us', number(cells[3]), i))
        window_facts.append(('q5_b32_c16_frames_inflight', number(cells[9]), i))
    m = re.search(r'max_inflight_requests` (\d+), and the measured occupancy is (\d+(?:\.\d+)?)', line)
    if m:
        window_facts.append(('max_inflight_requests', int(m.group(1)), i))
        window_facts.append(('measured_frame_occupancy', float(m.group(2)), i))
    m = re.search(r'(\d+) callers each wait\s*$', line)
    if m:
        window_facts.append(('q5_b32_c16_callers', int(m.group(1)), i))
write('lease-window.csv', ['metric', 'value'], [(ln, metric, val) for metric, val, ln in window_facts])

# Platform constants parsed from the report of record and the packed-wide spec.
results_text = fair
def line_of(pattern):
    for i, line in enumerate(results_text, 1):
        if re.search(pattern, line):
            return i, line
    raise SystemExit('platform fact not found: %s' % pattern)

platform = []
ln, line = line_of(r'16 vCPU; 124,928 MiB')
m = re.search(r'\((\d+) vCPU', line)
platform.append(('vcpu', int(m.group(1)), ln))
m = re.search(r'= ([\d.]+) GiB physical', line)
platform.append(('ram_gib', float(m.group(1)), ln))
ln, line = line_of(r'MemoryMax=17179869184')
platform.append(('fair_cap_gib', int(re.search(r'MemoryMax=(\d+)', line).group(1)) / 2**30, ln))
ln, line = line_of(r'placement `max_distance=1`')
platform.append(('placement_max_distance', int(re.search(r'max_distance=(\d+)', line).group(1)), ln))
ln, line = line_of(r'-48 has 350 GiB of page cache')
platform.append(('nat48_cap_gib', int(re.search(r'has (\d+) GiB', line).group(1)), ln))
ln, line = line_of(r'each owner 85,899,345,920 B \(80 GiB\)')
platform.append(('par_owner_cap_gib', int(re.search(r'each owner [\d,]+ B \((\d+) GiB\)', line).group(1)), ln))
ln, line = line_of(r'375,809,638,400 \(350 GiB')
platform.append(('par_nat48_cap_gib', int(re.search(r'\((\d+) GiB', line).group(1)), ln))
ln, line = line_of(r'\(112 GiB\)')
platform.append(('par_coord_cap_gib', int(re.search(r'\((\d+) GiB\)', line).group(1)), ln))
packed_spec = json.loads((EVIDENCE / 'pack-wide-dist-spec.json').read_text())
first_packed = json.loads((EVIDENCE / 'pack-wide-dist-1024-result.json').read_text())
platform.append(('pack_coord_cache_gib', first_packed['phases'][0]['coordinator_cache_bytes'] / 2**30, 1))
platform.append(('pack_coord_cap_gib', packed_spec['host_setup']['coordinator_page_cache_bytes'] / 2**30, 1))
platform.append(('pack_owner_cap_gib', packed_spec['host_setup']['owner_page_cache_bytes'] / 2**30, 1))
native_spec = json.loads((EVIDENCE / 'pack-wide-native-spec.json').read_text())
platform.append(('pack_native_cap_gib', native_spec['host_setup']['twin_page_cache_bytes'] / 2**30, 1))
write('platform.csv', ['metric', 'value'], [(ln, metric, val) for metric, val, ln in platform])

manifest = {
    'inputs': {
        'evidence/RESULTS.md': {'sha256': digest(FAIR), 'lines': len(fair)},
        'evidence/PACK.md': {'sha256': digest(EVIDENCE / 'PACK.md')},
        'evidence/pack-pairs.csv': {'sha256': digest(EVIDENCE / 'pack-pairs.csv')},
        'evidence/gap-decomposition.csv': {'sha256': digest(EVIDENCE / 'gap-decomposition.csv')},
        'evidence/perftest-1024.txt': {'sha256': digest(EVIDENCE / 'perftest-1024.txt')},
        'evidence/GAPS.md': {'sha256': digest(EVIDENCE / 'GAPS.md')},
        'evidence/KERNEL-PATH.md': {'sha256': digest(EVIDENCE / 'KERNEL-PATH.md')},
        'evidence/SPIN-AB.md': {'sha256': digest(EVIDENCE / 'SPIN-AB.md')},
        'evidence/run8-net_floor.csv': {'sha256': digest(EVIDENCE / 'run8-net_floor.csv')},
        'evidence/ab_warm.csv': {'sha256': digest(EVIDENCE / 'ab_warm.csv')},
        'evidence/gcp-kv-comparison-2026-11-03-report.md': {'sha256': digest(EVIDENCE / 'gcp-kv-comparison-2026-11-03-report.md')},
        'evidence/gcp-kv-comparison-2026-11-03-matched-1kib-summary.json': {'sha256': digest(EVIDENCE / 'gcp-kv-comparison-2026-11-03-matched-1kib-summary.json')},
        'evidence/gcp-kv-comparison-2026-11-03-setup.json': {'sha256': digest(EVIDENCE / 'gcp-kv-comparison-2026-11-03-setup.json')},
        'evidence/diag1-r1-comparison.csv': {'sha256': digest(EVIDENCE / 'diag1-r1-comparison.csv')},
         'evidence/brief-2026-11-10-populations.csv': {'sha256': digest(EVIDENCE / 'brief-2026-11-10-populations.csv')},
         'evidence/brief-2026-11-10-per-node-64k.csv': {'sha256': digest(EVIDENCE / 'brief-2026-11-10-per-node-64k.csv')},
         'evidence/survey-2026-11-07-historical.json': {'sha256': digest(EVIDENCE / 'survey-2026-11-07-historical.json')},
         'evidence/campaign-b-report.md': {'sha256': digest(EVIDENCE / 'campaign-b-report.md')},
         'evidence/PARALLEL-PLAN.md': {'sha256': digest(EVIDENCE / 'PARALLEL-PLAN.md')},
         'evidence/CAMPAIGN-LOG.md': {'sha256': digest(EVIDENCE / 'CAMPAIGN-LOG.md')},
         'evidence/pack-rehearsal-lifecycle.json': {'sha256': digest(EVIDENCE / 'pack-rehearsal-lifecycle.json')},
         'evidence/pack-rehearsal-digest.json': {'sha256': digest(EVIDENCE / 'pack-rehearsal-digest.json')},
        'evidence/pack-native-comparison.csv': {'sha256': digest(EVIDENCE / 'pack-native-comparison.csv')},
        'evidence/pack-native-report.json': {'sha256': digest(EVIDENCE / 'pack-native-report.json')},
        'evidence/pack-dist-comparison.csv': {'sha256': digest(EVIDENCE / 'pack-dist-comparison.csv')},
        'evidence/pack-dist-report.json': {'sha256': digest(EVIDENCE / 'pack-dist-report.json')},
        'evidence/pack-dist-case-checkpoint.json': {'sha256': digest(EVIDENCE / 'pack-dist-case-checkpoint.json')},
        'evidence/pack-wide-dist-comparison.csv': {'sha256': digest(EVIDENCE / 'pack-wide-dist-comparison.csv')},
        'evidence/pack-wide-native-comparison.csv': {'sha256': digest(EVIDENCE / 'pack-wide-native-comparison.csv')},
        'evidence/pack-wide-dist-report.json': {'sha256': digest(EVIDENCE / 'pack-wide-dist-report.json')},
        'evidence/pack-wide-native-report.json': {'sha256': digest(EVIDENCE / 'pack-wide-native-report.json')},
        'evidence/pack-wide-dist-matrix.json': {'sha256': digest(EVIDENCE / 'pack-wide-dist-matrix.json')},
        'evidence/pack-wide-native-matrix.json': {'sha256': digest(EVIDENCE / 'pack-wide-native-matrix.json')},
        'evidence/pack-wide-dist-spec.json': {'sha256': digest(EVIDENCE / 'pack-wide-dist-spec.json')},
        'evidence/pack-wide-native-spec.json': {'sha256': digest(EVIDENCE / 'pack-wide-native-spec.json')},
        **packed_inputs,
    },
    'outputs': {p.name: {'sha256': digest(p)} for p in sorted(DATA.glob('*.csv'))},
    'totals': totals,
    'constants': constants,
}
(HERE / 'inputs.json').write_text(json.dumps(manifest, indent=2, sort_keys=True) + '\n')
print(json.dumps(manifest['totals'], sort_keys=True))
for name in sorted(p.name for p in DATA.glob('*.csv')):
    print('wrote', name)
