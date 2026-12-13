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
            'spend_usd': number(re.findall(r'USD ([\d.]+)', c[5])[-1]),
        }
        continue
    assert c[0].isdigit(), c
    win.append([ln, integer(c[0]), c[1], integer(c[2]), c[3], number(c[4]), c[5]])
write('windows.csv', ['window', 'arm', 'owners', 'cells', 'spend_usd', 'status'], win)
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

# Pack on/off, all rows of the window-1 table.
line, header, rows = find_table(fair, ['| cell | arm | API p99 | resp p99 | frames |'])
pack = []
for ln, c in rows:
    pack.append([ln, c[0], c[1], number(c[2]), number(c[3]), integer(c[4]),
                 number(c[5]), number(c[6]), number(c[7]), number(c[8]), number(c[9]),
                 integer(c[10]), number(c[11]), c[12], number(c[12]),
                 c[13], number(c[13]), number(c[14])])
write('pack.csv', ['cell', 'arm', 'api_p99', 'resp_p99', 'frames', 'values_per_frame',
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

# --------------------------------------------------------------- campaign B

cb = lines_of(CB)
line, header, rows = find_table(cb, ['| Workload | Native 64 B | Native 128 B | Native 1 KiB |'])
cbr = []
for ln, c in rows:
    cbr.append([ln, c[0]] + [number(x) for x in c[1:]])
write('campaignb-results.csv', ['workload', 'native64', 'native128', 'native1k',
                                'dist1k', 'ratio'], cbr)

line, header, rows = find_table(cb, ['| Cell | Native ops/s (p50', 'Native ÷ distributed |'])
cbk = []
for ln, c in rows:
    cbk.append([ln, c[0], number(c[1]), number(c[2]), number(c[3])])
write('campaignb-kv.csv', ['cell', 'native_rate', 'dist_rate', 'ratio'], cbk)

# Same-memory table is the second table with the same header.
line, header, rows = find_table(cb, ['| Cell | Native ops/s (p50', 'Native ÷ distributed |'],
                                start=line + 1)
cbm = []
for ln, c in rows:
    cbm.append([ln, c[0], number(c[1]), number(c[2]), number(c[3])])
write('campaignb-memory.csv', ['cell', 'native_rate', 'dist_rate', 'ratio'], cbm)

# Deliverables of the pack and gap analyses, copied for traceability.
for name, source in (
        ('evidence/PACK.md', EVIDENCE / 'PACK.md'),
        ('evidence/pack-pairs.csv', EVIDENCE / 'pack-pairs.csv'),
        ('evidence/LAUNCH-PLAN.md', EVIDENCE / 'LAUNCH-PLAN.md')):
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

manifest = {
    'inputs': {
        'evidence/RESULTS.md': {'sha256': digest(FAIR), 'lines': len(fair)},
        'evidence/campaign-b-report.md': {'sha256': digest(CB), 'lines': len(cb)},
        'evidence/PACK.md': {'sha256': digest(EVIDENCE / 'PACK.md')},
        'evidence/pack-pairs.csv': {'sha256': digest(EVIDENCE / 'pack-pairs.csv')},
        'evidence/LAUNCH-PLAN.md': {'sha256': digest(EVIDENCE / 'LAUNCH-PLAN.md')},
        'evidence/gap-decomposition.csv': {'sha256': digest(EVIDENCE / 'gap-decomposition.csv')},
        'evidence/perftest-1024.txt': {'sha256': digest(EVIDENCE / 'perftest-1024.txt')},
        'evidence/GAPS.md': {'sha256': digest(EVIDENCE / 'GAPS.md')},
        'evidence/run8-net_floor.csv': {'sha256': digest(EVIDENCE / 'run8-net_floor.csv')},
        'evidence/ab_warm.csv': {'sha256': digest(EVIDENCE / 'ab_warm.csv')},
    },
    'outputs': {p.name: {'sha256': digest(p)} for p in sorted(DATA.glob('*.csv'))},
    'totals': totals,
    'constants': constants,
}
(HERE / 'inputs.json').write_text(json.dumps(manifest, indent=2, sort_keys=True) + '\n')
print(json.dumps(manifest['totals'], sort_keys=True))
for name in sorted(p.name for p in DATA.glob('*.csv')):
    print('wrote', name)
