#!/usr/bin/env python3
"""Independent acceptance checks for the 2026-12-13 brief.

Re-parses the source reports, recomputes every number macro, checks the figure
manifests, and checks the compiled PDF text and page count. Imports no generator.
Never runs a benchmark or a repository test suite.
"""
import csv
import hashlib
import json
import re
import subprocess
import sys
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

HERE = Path(__file__).resolve().parent
DATA = HERE / 'data'
EVIDENCE = HERE / 'evidence'


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def fail(message):
    print('FAIL:', message)
    sys.exit(1)


def read_csv(name):
    with (DATA / name).open(newline='') as handle:
        return list(csv.DictReader(handle))


def read_rows(path):
    with path.open(newline='') as handle:
        return list(csv.DictReader(handle))


# --------------------------------------------------------------- source hashes

inputs = json.loads((HERE / 'inputs.json').read_text())
for name, meta in inputs['inputs'].items():
    path = HERE / name
    if not path.exists():
        fail('missing input ' + name)
    if sha(path) != meta['sha256']:
        fail('input hash changed: ' + name)
for name, meta in inputs['outputs'].items():
    path = DATA / name
    if sha(path) != meta['sha256']:
        fail('output hash changed: ' + name)

# Re-parse RESULTS.md tables and compare the extracted CSVs row by row.
text = (EVIDENCE / 'RESULTS.md').read_text().splitlines()


def source_table(tokens, after=0):
    for i in range(after, len(text)):
        line = text[i].strip()
        if line.startswith('|') and all(t in line for t in tokens):
            header = [c.strip() for c in line.strip('|').split('|')]
            rows = []
            j = i + 2
            while j < len(text) and text[j].strip().startswith('|'):
                rows.append((j + 1, [c.strip() for c in text[j].strip().strip('|').split('|')]))
                j += 1
            return header, rows
    fail('source table not found: %s' % tokens)


def fnum(token):
    token = token.replace(',', '').replace('x', '').replace('%', '')
    match = re.search(r'-?\d+(?:\.\d+)?', token)
    if not match:
        fail('not a number: %r' % token)
    return float(match.group())


checks = 0
for name, tokens, cols in (
        ('q1-rate.csv', ['native o1 ops/s', 'native/dist o5'],
         ['b', 'workload', 'n', 'nat_o1', 'nat_o2', 'nat_o5', 'dist_o1', 'dist_o2',
          'dist_o5', 'ratio_o1', 'ratio_o2', 'ratio_o5']),
        ('q1-latency.csv', ['native o1 p50', 'dist o5 p99'],
         ['b', 'workload', 'n', 'nat_o1_p50', 'nat_o2_p50', 'nat_o5_p50',
          'dist_o1_p50', 'dist_o2_p50', 'dist_o5_p50', 'nat_o1_p99',
          'nat_o2_p99', 'nat_o5_p99', 'dist_o1_p99', 'dist_o2_p99', 'dist_o5_p99'])):
    header, rows = source_table(tokens)
    data = read_csv(name)
    if len(data) != len(rows):
        fail('%s row count %d != %d' % (name, len(data), len(rows)))
    for got, (line, cells) in zip(data, rows):
        if int(got['source_line']) != line:
            fail('%s line mismatch' % name)
        offset = 3 if name == 'q1-rate.csv' else 3
        for index, cell in enumerate(cells[offset:]):
            want = fnum(cell)
            got_value = float(got[cols[offset + index]])
            if abs(got_value - want) > 1e-6:
                fail('%s row %s cell %d: %s != %s' % (name, line, index, got_value, want))
            checks += 1

# Re-parse the GCP-fix and parallel-regime tables. Every numeric CSV cell must
# appear in the source table block, and every block has its expected row count.
def floats(cell):
    cell = cell.replace(',', '').replace('\u2212', '-')
    return [float(x) for x in re.findall(r'(?<![\d.])-?\d+(?:\.\d+)?', cell)]


def block_span(tokens, after=0):
    for i in range(after, len(text)):
        line = text[i].strip()
        if line.startswith('|') and all(t in line for t in tokens):
            rows = []
            j = i + 2
            while j < len(text) and text[j].strip().startswith('|'):
                rows.append((j + 1, [c.strip() for c in text[j].strip().strip('|').split('|')]))
                j += 1
            return i, rows
    fail('source block not found: %s' % tokens)


def check_block(name, rows, count, src_count=None):
    global checks
    data = read_csv(name)
    src_count = count if src_count is None else src_count
    if len(data) != count or len(rows) != src_count:
        fail('%s row count %d/%d != %d/%d' % (name, len(data), len(rows), count, src_count))
    pool = set()
    for _, cells in rows:
        for cell in cells:
            pool.update(round(v, 3) for v in floats(cell))
    for row in data:
        for key, val in row.items():
            if key == 'source_line' or val == '':
                continue
            try:
                value = float(val)
            except ValueError:
                continue
            if round(value, 3) not in pool:
                fail('%s %s: %s not in source table' % (name, key, val))
            checks += 1


BLOCKS = (
    ('gcp-poll-3r.csv', ['| Cell | Arm | Calls/s mean [min, max] | p50 µs | p99 µs | p999 µs |'], 6),
    ('gcp-poll-diag1.csv', ['| Cell | Int. calls/s | Poll4 calls/s | Rate '], 6),
    ('gcp-q2-8shard.csv', ['| Arm | Successes | Rejects | Realized/s |'], 4),
    ('gcp-q5b-c16.csv', ['| Arm | Batches/s | Keys/s | p50 µs | p99 µs | Mean in flight |'], 3),
    ('gcp-q6-concurrent.csv', ['| Backend | Total calls/s | Get p50 µs |'], 2),
    ('gcp-pub.csv', ['| Arm | Calls/s mean [min, max] | p50 µs | p99 µs | p999 µs | Mean in flight |'], 3),
    ('gcp-spin.csv', ['| Arm | Calls/s mean [min, max] | p50 µs | p99 µs | Mean in flight |'], 3),
    ('gcp-q2-3r.csv', ['| Cell | Offered/s | Rejects | Realized/s mean [min, max] |'], 10),
    ('gcp-q5-3r.csv', ['| Cell | Batches/s mean [min, max] | Keys/s |'], 4),
    ('gcp-q6-3r.csv', ['| Cell | Total calls/s mean [min, max] | s |'], 4),
    ('gcp-floors.csv', ['| Pattern | Mode | QD | IOPS r0 / r1 / r2 |'], 12),
    ('gcp-trace.csv', ['| Mode | Rep | Host interval mean / p50 / p99'], 6),
    ('par-summary.csv', ['| Point | dist 1+5 ops/s | native -16 ops/s | native -48 ops/s |'], 7),
    ('par-fill.csv', ['| Backend | Size | Entries (fill-rate) |'], 6),
    ('par-reopen.csv', ['| Backend | Size | Read rows s |'], 6),
    ('par-replay.csv', ['| Backend | Depth | Callers | Calls/s |'], 12),
    ('par-spread.csv', ['| Backend | Point | Throughput (reps 1/2/3) |'], 6),
)
for name, tokens, count in BLOCKS:
    _, rows = block_span(tokens)
    check_block(name, rows, count)

# Tables that appear twice in the report: load, latency and crossover.
for name, count in (('par-load-1k.csv', 15), ('par-lat-1k.csv', 15)):
    tokens = (['| workload | c | dist ops/s | dist per host | dist per USD-h |']
              if name.startswith('par-load') else ['| workload | c | dist p50 | p99 | p999 |'])
    _, rows = block_span(tokens)
    check_block(name, rows, count)
for name, count in (('par-load-64k.csv', 8), ('par-lat-64k.csv', 8)):
    tokens = (['| workload | c | dist ops/s | dist per host | dist per USD-h |']
              if name.startswith('par-load') else ['| workload | c | dist p50 | p99 | p999 |'])
    i, _ = block_span(tokens)
    _, rows = block_span(tokens, i + 1)
    check_block(name, rows, count)
_, rows = block_span(['| workload | c | dist ops/s | -16 ops/s | -48 ops/s |'])
check_block('par-cross.csv', rows, 23)
_, rows = block_span(['| Window | Unit | Fleet | Hosts | Cells | Spend USD |'])
check_block('par-windows.csv', rows[:4], 4)

# The hit table is split into field and device rows by the extractor.
_, hit_rows = block_span(['| Case | read c1 | read c16 | read c64 |'])
check_block('par-hit.csv', hit_rows, 7, src_count=10)
check_block('par-hit-device.csv', [r for r in hit_rows if 'device' in r[1][0]], 4,
            src_count=4)

# Footprint prose: every value quoted must be in the report or the gap analysis.
present = ' '.join(' '.join(text).split()) + ' ' + ' '.join(
    (EVIDENCE / 'GAPS.md').read_text().split())
foot = read_csv('par-footprint.csv')[0]
for key, val in foot.items():
    if key == 'source_line' or val == '':
        continue
    if val not in present:
        fail('footprint value %s = %s not in evidence' % (key, val))
    checks += 1

# Cross-store comparison sources.
matched = json.loads((EVIDENCE /
                      'gcp-kv-comparison-2026-11-03-matched-1kib-summary.json').read_text())
setup = json.loads((EVIDENCE / 'gcp-kv-comparison-2026-11-03-setup.json').read_text())
report_text = (EVIDENCE / 'gcp-kv-comparison-2026-11-03-report.md').read_text()
for needle in ('one coordinator and five storage hosts', 'z4m-highmem-16',
               'us-central1-a', 'concurrency 16'):
    if needle not in report_text:
        fail('3 November report misses: ' + needle)
    checks += 1
profile_map = {'read': 'read-concurrent', 'put': 'write-concurrent',
               'get_many': 'read-many32'}
matched_rows = {(r['backend'], r['profile']): r for r in matched}
x1 = read_csv('cross-1kib.csv')
if len(x1) != 21:
    fail('cross-1kib.csv has %d rows' % len(x1))
for row in x1:
    src = matched_rows[(row['store'], profile_map[row['profile']])]
    for cell, field in (('p50_us', 'p50_us'), ('p99_us', 'p99_us'),
                        ('calls_per_second', 'calls_per_second')):
        if abs(float(row[cell]) - src[field]) > 1e-6:
            fail('cross-1kib %s %s does not match matched summary' % (row['store'], cell))
    checks += 1
if len(setup['jobs']) != 28:
    fail('setup file has %d jobs' % len(setup['jobs']))
for job in setup['jobs']:
    if (job['keys'], job['concurrency'], job['value_size']) != (4096, 16, 1024):
        fail('setup job shape changed: %s' % job)
    checks += 1

pop = read_rows(EVIDENCE / 'brief-2026-11-10-populations.csv')
c1_src = {}
k64_src = {}
for row in pop:
    store = row['label']
    if (row['cohort'] == 'primary_rf1' and row['outcome'] == 'success'
            and row['value_bytes'] == '1024' and row['concurrency'] == '1'
            and row['profile'] == 'point-mixed'
            and row['operation'] in ('read', 'put')):
        c1_src[(store, row['operation'])] = row
    if (row['cohort'] == 'primary_rf1' and row['outcome'] == 'success'
            and row['value_bytes'] == '65536' and row['concurrency'] == '16'
            and row['profile'] == 'write-concurrent' and row['operation'] == 'put'):
        k64_src[store] = row
for row in read_csv('cross-c1.csv'):
    src = c1_src[(row['store'], row['operation'])]
    for cell, field in (('p50_us', 'api_p50_us'), ('p99_us', 'api_p99_us')):
        if abs(float(row[cell]) - float(src[field])) > 1e-6:
            fail('cross-c1 %s %s does not match populations.csv' % (row['store'], cell))
    if row['runs'] != src['median_runs']:
        fail('cross-c1 runs mismatch: %s' % row['store'])
    checks += 1
for row in read_csv('cross-64k.csv'):
    src = k64_src[row['store']]
    if abs(float(row['p50_us']) - float(src['api_p50_us'])) > 1e-6:
        fail('cross-64k %s does not match populations.csv' % row['store'])
    checks += 1

diag_src = read_rows(EVIDENCE / 'diag1-r1-comparison.csv')
for row in read_csv('cross-diag1.csv'):
    op = 'get_many' if row['cell'] == 'get_many_c16' else row['operation']
    conc = row['concurrency']
    matches = [r for r in diag_src
               if r['status'] == 'completed' and r['outcome'] == 'success'
               and r['cohort'] == 'q1' and r['value_bytes'] == '1024'
               and r['operation'] == op and r['concurrency'] == conc
               and r['keys'] == '4194304'
               and ('poll4' in r['case_id']) == (row['mode'] == 'polled')
               and '-q1-diag-poll-' in r['case_id']]
    if len(matches) != 1:
        fail('diag1 source row count for %s/%s: %d' % (row['cell'], row['mode'], len(matches)))
    src = matches[0]
    for cell, field in (('p50_us', 'api_p50_us'), ('p99_us', 'api_p99_us'),
                        ('calls_per_second', 'case_success_calls_per_second')):
        if abs(float(row[cell]) - float(src[field])) > 1e-6:
            fail('cross-diag1 %s %s mismatch' % (row['cell'], cell))
    checks += 1

header, rows = source_table(
    ['| Cell | Dist. calls/s | Native calls/s | Native/dist |'])
native_src = {c[0]: c for _, c in rows}
for row in read_csv('cross-native.csv'):
    label = {'read_c1': 'read 1 KiB c1', 'put_c1': 'put 1 KiB c1',
             'read_c16': 'read 1 KiB c16', 'put_c16': 'put 1 KiB c16',
             'get_many_c16': 'get_many-32 c16'}[row['cell']]
    src = native_src[label]
    for cell, index in (('native_p50', 5), ('native_p99', 7)):
        if abs(float(row[cell]) - fnum(src[index])) > 1e-6:
            fail('cross-native %s %s mismatch' % (row['cell'], cell))
    checks += 1

# Native pack-off rows are extracted from the pack-native comparison CSV.
pn_src = read_rows(EVIDENCE / 'pack-native-comparison.csv')
pn_out = read_csv('pack-native.csv')
if len(pn_src) != len(pn_out):
    fail('pack-native row count mismatch')
for row, src in zip(pn_out, pn_src):
    if row['value_size'] != src['value_size'] or row['workload'] != src['workload']:
        fail('pack-native identity mismatch')
    if (row['plan'] == 'reviewed') != (src['value_size'] == '4096'):
        fail('pack-native plan label mismatch')
    for cell, field in (('callers', 'callers'), ('ops_per_second', 'ops_per_second'),
                        ('p50_us', 'p50_micros'), ('p99_us', 'p99_micros'),
                        ('p999_us', 'p999_micros'), ('reopen_s', 'reopen_seconds'),
                        ('fill_ops_per_second', 'fill_ops_per_second')):
        if abs(float(row[cell]) - float(src[field])) > 1e-6:
            fail('pack-native %s mismatch' % cell)
    checks += 1

# Completed distributed 1 KiB pack rows against comparison.csv and report JSON.
pd_src = read_rows(EVIDENCE / 'pack-dist-comparison.csv')
pd_out = read_csv('pack-dist.csv')
if len(pd_src) != 5 or len(pd_out) != len(pd_src):
    fail('pack-dist row count mismatch')
report = json.loads((EVIDENCE / 'pack-dist-report.json').read_text())
if not report.get('complete') or len(report.get('rows', [])) != 5:
    fail('pack-dist report is not the completed five-row window')
rep_by_wl = {r['workload']: r for r in report['rows']}
for row, src in zip(pd_out, pd_src):
    if row['workload'] != src['workload'] or int(row['callers']) != int(src['callers']):
        fail('pack-dist identity mismatch')
    if abs(float(row['ops_per_second']) - float(src['ops_per_second'])) > 1e-6:
        fail('pack-dist ops mismatch')
    if abs(float(row['ops_per_second']) -
           float(rep_by_wl[row['workload']]['ops_per_second'])) > 1e-6:
        fail('pack-dist report/comparison mismatch')
    for cell, field in (('p50_us', 'p50_micros'), ('p99_us', 'p99_micros'),
                        ('p999_us', 'p999_micros'), ('reopen_s', 'reopen_seconds'),
                        ('fill_ops_per_second', 'fill_ops_per_second'),
                        ('owner_hit_ratio', 'owner_hit_ratio'),
                        ('owner_footprint_bpb',
                         'owner_footprint_bytes_per_value_byte'),
                        ('owner_cache_served_bytes', 'owner_cache_served_bytes'),
                        ('owner_cache_residency_bytes',
                         'owner_cache_residency_bytes'),
                        ('coordinator_cache_bytes', 'coordinator_cache_bytes')):
        want = src[field]
        if want == '':
            if row[cell] != '':
                fail('pack-dist unexpected value for %s' % cell)
        elif abs(float(row[cell]) - float(want)) > 1e-6:
            fail('pack-dist %s mismatch' % cell)
    residency = float(row['owner_cache_residency_bytes'])
    hosts = int(row['hosts'])
    if abs(float(row['owner_residency_per_owner_gb']) -
           residency / (hosts - 1) / 1e9) > 1e-6:
        fail('pack-dist derived residency mismatch')
    checks += 1

# Packed-wide round: re-read the six raw case results and check every extracted
# packed-wide row and matched pair.
pw_out = read_csv('packed-wide.csv')
pw_pairs = read_csv('packed-wide-pairs.csv')
if len(pw_out) != 48 or len(pw_pairs) != 24:
    fail('packed-wide row counts: %d rows, %d pairs' % (len(pw_out), len(pw_pairs)))
pw_by_key = {(r['backend'], int(r['value_size']), r['workload'], int(r['callers'])): r
             for r in pw_out}
for arm in ('dist', 'native'):
    comp = read_rows(EVIDENCE / ('pack-wide-%s-comparison.csv' % arm))
    comp_by_case = {r['case_id']: r for r in comp}
    matrix = json.loads((EVIDENCE / ('pack-wide-%s-matrix.json' % arm)).read_text())
    keys_by_case = {job['case_id']: int(job['keys']) for job in matrix['jobs']}
    for size in (1024, 4096, 16384):
        res = json.loads((EVIDENCE / ('pack-wide-%s-%d-result.json' % (arm, size))).read_text())
        case_id = res['case_id']
        for ph in res['phases']:
            callers = int(ph['callers'])
            wl = ph['workload']['name']
            row = pw_by_key[(arm, size, wl, callers)]
            if row['case_id'] != case_id:
                fail('packed-wide case id mismatch')
            if abs(float(row['ops_per_second']) - float(ph['ops_per_second'])) > 1e-6:
                fail('packed-wide rate mismatch: %s %d %s' % (arm, size, wl))
            if abs(float(row['p50_us']) - float(ph['latency_micros']['p50'])) > 1e-6:
                fail('packed-wide p50 mismatch')
            if abs(float(row['p99_us']) - float(ph['latency_micros']['p99'])) > 1e-6:
                fail('packed-wide p99 mismatch')
            if int(row['entries']) != keys_by_case[case_id]:
                fail('packed-wide entry count mismatch')
            if int(row['hosts']) != int(comp_by_case[case_id]['hosts']):
                fail('packed-wide host count mismatch')
            if abs(float(row['fill_ops_per_second']) - float(res['fill']['ops_per_second'])) > 1e-6:
                fail('packed-wide fill mismatch')
            checks += 1
for pair in pw_pairs:
    d = pw_by_key[('dist', int(pair['value_size']), pair['workload'], int(pair['callers']))]
    n = pw_by_key[('native', int(pair['value_size']), pair['workload'], int(pair['callers']))]
    if abs(float(pair['ratio']) - float(d['ops_per_second']) / float(n['ops_per_second'])) > 1e-9:
        fail('packed-wide pair ratio mismatch')
    if abs(float(pair['dist_ops_per_second']) - float(d['ops_per_second'])) > 1e-6:
        fail('packed-wide pair dist mismatch')
    checks += 1

# Platform constants parsed from the report and the packed-wide specification.
for row in read_csv('platform.csv'):
    if row['metric'] == 'vcpu' and float(row['value']) != 16:
        fail('platform vcpu mismatch')
    if row['metric'] == 'par_owner_cap_gib' and float(row['value']) != 80:
        fail('platform owner cap mismatch')
    checks += 1
for pair in pw_pairs:
    d = pw_by_key[('dist', int(pair['value_size']), pair['workload'], int(pair['callers']))]
    n = pw_by_key[('native', int(pair['value_size']), pair['workload'], int(pair['callers']))]
    for col_pair, col_d, col_n in (
            ('dist_hit', 'owner_hit_ratio', 'owner_hit_ratio'),
            ('dist_footprint_bpb', 'owner_footprint_bpb', 'owner_footprint_bpb'),
            ('dist_reopen_s', 'reopen_case_s', 'reopen_case_s'),
            ('nat_reopen_s', 'reopen_case_s', 'reopen_case_s'),
            ('dist_fill_ops', 'fill_ops_per_second', 'fill_ops_per_second'),
            ('entries', 'entries', 'entries')):
        want = d[col_d] if col_d.startswith('owner') or col_d in ('fill_ops_per_second', 'reopen_case_s') else n[col_n]
        if col_d in ('reopen_case_s', 'fill_ops_per_second', 'entries'):
            want = d[col_d] if col_pair.startswith('dist') or col_pair == 'entries' else n[col_n]
        if str(pair[col_pair]) != '' and str(want) != '':
            if abs(float(pair[col_pair]) - float(want)) > 1e-6:
                fail('packed-wide pair column mismatch: %s' % col_pair)
    checks += 1

# Recompute every number macro from its recorded spec.
specs = json.loads((HERE / 'numbers-spec.json').read_text())['specs']
macros = {}
for line in (HERE / 'numbers.tex').read_text().splitlines():
    match = re.match(r'\\expandafter\\gdef\\csname n@\\detokenize\{(.+?)\}\\endcsname\{(.*)\}$', line)
    if match:
        macros[match.group(1)] = match.group(2)
if not macros:
    fail('no macros parsed')


def select(rows, spec):
    chosen = []
    for row in rows:
        if all(str(row[k]) == str(v) for k, v in spec.get('where', {}).items()):
            chosen.append(row)
    for key, allowed in spec.get('where_in', {}).items():
        allowed = [str(a) for a in allowed]
        chosen = [r for r in chosen if r[key] in allowed]
    if not chosen:
        fail('no source row for spec %r' % spec)
    return chosen


def raw_selector(file, sel):
    file = sel.get('file', file)
    chosen = select(read_csv(file), sel)
    cells = [float(row[col]) for row in chosen for col in sel['cols']]
    agg = sel.get('agg', 'first')
    if agg == 'first':
        return cells[0]
    if agg == 'min':
        return min(cells)
    if agg == 'max':
        return max(cells)
    if agg == 'sum':
        return sum(cells)
    if agg == 'mean':
        return sum(cells) / len(cells)
    fail('unknown aggregation: ' + agg)


def raw_value(spec):
    rows = read_csv(spec['file'])
    chosen = select(rows, spec)
    if spec.get('raw'):
        return chosen[0][spec['cols'][0]]
    if 'num' in spec:
        cells = [float(row[spec['num']]) / float(row[spec['den']]) for row in chosen]
    else:
        cells = [float(row[col]) for row in chosen for col in spec['cols']]
    agg = spec.get('agg', 'first')
    if agg == 'first':
        return cells[0]
    if agg == 'min':
        return min(cells)
    if agg == 'max':
        return max(cells)
    if agg == 'sum':
        return sum(cells)
    if agg == 'mean':
        return sum(cells) / len(cells)
    fail('unknown aggregation: ' + agg)


def render(spec):
    file = spec['file']
    if 'pct' in spec:
        c = raw_selector(file, spec['pct']['control'])
        a = raw_selector(file, spec['pct']['arm'])
        return (a / c - 1) * 100
    if 'ratio_of' in spec:
        n = raw_selector(file, spec['ratio_of']['num'])
        d = raw_selector(file, spec['ratio_of']['den'])
        return n / d
    if 'diff' in spec:
        p = raw_selector(file, spec['diff']['pos'])
        n = raw_selector(file, spec['diff']['neg'])
        return p - n
    return raw_value(spec)


def show(spec, value):
    if spec.get('raw'):
        return str(value)
    value = value * spec.get('scale', 1)
    fmt = spec.get('fmt', '{:.1f}')
    m = re.fullmatch(r'\{([+]?):\.(\d+)f\}', fmt)
    if m:
        sign, digits = m.groups()
        q = Decimal(str(value)).quantize(Decimal(1).scaleb(-int(digits)),
                                         rounding=ROUND_HALF_UP)
        text = ('%.' + digits + 'f') % q
        if sign and q >= 0:
            text = '+' + text
    else:
        text = fmt.format(value)
    if spec.get('group'):
        head, sep, tail = text.partition('.')
        text = '{:,}'.format(int(head)) + sep + tail
    return text


for spec in specs:
    key = spec['key']
    if key not in macros:
        fail('macro missing: ' + key)
    expected = show(spec, render(spec))
    if macros[key] != expected:
        fail('macro %s: %r != %r' % (key, macros[key], expected))
    checks += 1

# Totals from the extraction manifest.
totals = inputs['totals']
expected = {
    'w.cells': '{}'.format(totals['cells_total']),
    'w.dist_cells': '{}'.format(totals['distributed_cells']),
    'w.nat_cells': '{}'.format(totals['native_cells']),
}
for key, want in expected.items():
    if macros.get(key) != want:
        fail('total %s: %r != %r' % (key, macros.get(key), want))
    checks += 1

# Figures: hashes, font and width limits, plotted data hashes.
evidence = json.loads((HERE / 'evidence.json').read_text())
for name, meta in evidence['figures'].items():
    path = HERE / 'figures' / name
    if sha(path) != meta['sha256']:
        fail('figure changed: ' + name)
    if meta['min_font_pt'] < 7:
        fail('figure font too small: ' + name)
    if meta['width_in'] > 7.6:
        fail('figure too wide: ' + name)
    scale = min(1.0, 6.858 / meta['width_in'])
    if meta['min_font_pt'] * scale < 6.95:
        fail('effective printed font too small: %s %.2f pt' % (name, meta['min_font_pt'] * scale))
    for csv_name, digest in meta['plotted'].items():
        if sha(HERE / csv_name) != digest:
            fail('plotted data changed: ' + csv_name)
    checks += 1

# Older briefs remain present; the current brief carries its own decisions file.
for older in ('supervisor-brief-2026-11-10', 'supervisor-brief-2026-12-13'):
    if not (HERE.parent / older).is_dir():
        fail('older brief folder missing: ' + older)

# PDF: page count, undefined text, and every used macro value appears.
pdf = HERE / 'main.pdf'
info = subprocess.run(['pdfinfo', str(pdf)], capture_output=True, text=True, check=True).stdout
pages = int(re.search(r'^Pages:\s+(\d+)', info, re.M).group(1))
if not 15 <= pages <= 45:
    fail('unexpected page count %d' % pages)
plain = subprocess.run(['pdftotext', '-layout', str(pdf), '-'],
                       capture_output=True, text=True, check=True).stdout
compact = re.sub(r'[ \t]+', ' ', plain)
if 'Missing number' in plain or '??' in plain:
    fail('PDF has an unresolved macro or reference')

used = set()
for path in [HERE / 'main.tex'] + sorted(HERE.glob('sec-*.tex')) + sorted(HERE.glob('app-*.tex')):
    used.update(re.findall(r'\\N\{([^}]+)\}', path.read_text()))
for key in sorted(used):
    if key not in macros:
        fail('used macro not defined: ' + key)
    value = macros[key].replace(',', '')
    if value not in compact.replace(',', '') and value not in compact:
        fail('macro value not found in PDF: %s = %s' % (key, macros[key]))
    checks += 1

# Unit guard: a macro followed by k or M must not already be >= 1000, and its
# value must not already carry that unit. This catches thousand-fold scaling
# mistakes that a plain string-presence check would miss.
all_tex = [HERE / 'main.tex'] + sorted(HERE.glob('sec-*.tex')) + sorted(HERE.glob('app-*.tex'))
for path in all_tex:
    text = path.read_text()
    for m in re.finditer(r'\\N\{([^}]+)\}(\s*[kM])(?![a-zA-Z])', text):
        key = m.group(1)
        unit = m.group(2).strip()
        if key not in macros:
            continue
        raw = macros[key].strip()
        if raw.endswith(unit):
            fail('macro %s already ends with %s in %s' % (key, unit, path.name))
        numtxt = raw.replace(',', '').replace('%', '')
        try:
            num = float(numtxt)
        except ValueError:
            num = None
        if num is not None and num >= 1000:
            fail('macro %s = %s followed by %s in %s: likely unit error' %
                 (key, raw, unit, path.name))
        checks += 1

# No tables anywhere: source environments and generated table inputs must be gone.
if list(HERE.glob('tab-*.tex')):
    fail('tab-*.tex files remain')
all_tex = [HERE / 'main.tex'] + sorted(HERE.glob('sec-*.tex')) + sorted(HERE.glob('app-*.tex'))
for path in all_tex:
    text = path.read_text()
    if re.search(r'\\begin\{(table|tabular|tabularx|longtable|threeparttable)\*?\}', text):
        fail('table environment in ' + path.name)
    if re.search(r'\\input\{tab-', text) or '\\fitinput' in text:
        fail('table input in ' + path.name)
    checks += 1

# Text helper: drop references, citations, labels, figure file names and
# command names, but keep caption and prose text, then search for digits.
def forbid_digits(path, segment=None, label=''):
    text = path.read_text()
    if segment is not None:
        text = segment
    text = re.sub(r'(?m)(?<!\\)%.*$', '', text)
    text = re.sub(r'\\inlinefig\{[^}]*\}\{[^}]*\}\{(.*)\}\{[^}]*\}', r'\1', text)
    text = re.sub(r'\\(ref|eqref|cite|citep|label|includegraphics|path|url)\s*(?:\[[^\]]*\])?\{[^}]*\}', '', text)
    text = re.sub(r'\\begin\{[^}]*\}(\[[^\]]*\])?', '', text)
    text = re.sub(r'\\end\{[^}]*\}', '', text)
    text = re.sub(r'\\[a-zA-Z]+\*?', '', text)
    text = text.replace('{', '').replace('}', '')
    m = re.search(r'\d', text)
    if m:
        start = max(0, m.start() - 45)
        fail('%s has a digit before the evaluation: ...%s...' %
             (label or path.name, ' '.join(text[start:m.start() + 45].split())))

abstract_tex = (HERE / 'sec-abstract.tex').read_text()
m = re.search(r'\\begin\{abstract\}(.*?)\\end\{abstract\}', abstract_tex, re.S)
if not m:
    fail('abstract environment not found')
if '\\N{' in m.group(1):
    fail('abstract uses a numeric macro')
forbid_digits(HERE / 'sec-abstract.tex', m.group(1), 'abstract')
for bad_word in ('NVMe', 'lease', 'extent', 'frame', 'pack', 'fenc', 'tier', 'WAL', 'page-cache', 'page cache'):
    if re.search(bad_word, m.group(1), re.I):
        fail('abstract contains a mechanism name: ' + bad_word)
for path in (HERE / 'sec-intro.tex', HERE / 'sec-background.tex',
             HERE / 'sec-architecture.tex', HERE / 'sec-resource.tex',
             HERE / 'sec-implementation.tex'):
    for mon in re.finditer(r'\\N\{', path.read_text()):
        fail('%s uses a numeric macro before the evaluation' % path.name)
    forbid_digits(path)
    pre = path.read_text()
    pre = re.sub(r'(?m)(?<!\\)%.*$', '', pre)
    pre = re.sub(r'\\(ref|eqref|cite|citep|label|includegraphics|path|url)\s*(?:\[[^\]]*\])?\{[^}]*\}', '', pre)
    munit = re.search(r'\b(KiB|MiB|GiB|KB|MB|GB|ms|µs|\\us)\b|%', pre)
    if munit:
        fail('%s has a quantity/unit before the evaluation: %s' % (path.name, munit.group(0)))

# Abstract must have no digit in the rendered PDF either.
m = re.search(r'Abstract\s*(.*?)\s*1\s+Introduction', compact, re.S)
if not m:
    fail('rendered abstract not found')
if re.search(r'\d', m.group(1)):
    fail('rendered abstract contains a digit')

# One figure per evaluation question; the seven question labels must each own
# exactly one figure environment.
eval_src = (HERE / 'sec-evaluation.tex').read_text()
for label in ('sec:q1', 'sec:q2', 'sec:q3', 'sec:q4', 'sec:q5',
              'sec:q6', 'sec:stores'):
    pos = eval_src.find('\\label{%s}' % label)
    if pos < 0:
        fail('evaluation subsection missing: ' + label)
    after = eval_src[pos:]
    nxt = [i for i in (after.find('\\subsection{'), after.find('\\section{')) if i > 0]
    chunk = after[:min(nxt)] if nxt else after
    if chunk.count('\\widefig{') != 1:
        fail('%s has %d figures' % (label, chunk.count('\\widefig{')))
    checks += 1

# Figure files referenced by the document exist; expected result figures are
# present in the plot manifest.
fig_refs = set()
for path in all_tex:
    fig_refs.update(re.findall(r'\\includegraphics(?:\[[^\]]*\])?\{figures/([^}]+)\}', path.read_text()))
    fig_refs.update(re.findall(r'\\inlinefig\{([^}]+)\}', path.read_text()))
    fig_refs.update(re.findall(r'\\widefig\{([^}]+)\}', path.read_text()))
for name in sorted(fig_refs):
    if name.startswith('#'):
        continue
    if not name.endswith('.pdf'):
        name += '.pdf'
    path = HERE / 'figures' / name
    if not path.exists():
        fail('missing figure file: ' + name)
    checks += 1
for name in ('service.pdf', 'concurrency.pdf', 'parallel.pdf', 'packing.pdf',
             'writes.pdf', 'replay.pdf', 'cross-store.pdf',
             'curves-read-c16.pdf', 'curves-write-c16.pdf', 'curves-read32-c16.pdf',
             'curves-point-read-c1.pdf', 'curves-point-put-c1.pdf',
             'scoreboard.pdf', 'others.pdf', 'coherence.pdf'):
    if name not in evidence['figures']:
        fail('result figure missing from manifest: ' + name)
    checks += 1

# Figure decisions and keep list.
decisions = json.loads((HERE / 'figure-decisions.json').read_text())
old_figs = sorted(p.name for p in (HERE.parent / 'supervisor-brief-2026-11-10' / 'figures').glob('*.pdf'))
if sorted(decisions) != old_figs:
    fail('figure decisions do not cover the 10 November figure set')
kept = []
for name, meta in decisions.items():
    if meta.get('decision') not in ('keep', 'redo', 'drop'):
        fail('bad figure decision for ' + name)
    if meta['decision'] in ('keep', 'redo'):
        kept.append(name)
        if not (HERE / 'figures' / name).exists():
            fail('missing kept/redrawn figure: ' + name)
        if name not in evidence['figures']:
            fail('kept/redrawn figure missing from manifest: ' + name)
    else:
        if name in fig_refs:
            fail('dropped figure still referenced: ' + name)
new13 = ('motivation.pdf', 'evolution.pdf', 'architecture.pdf', 'write-path.pdf',
         'read-path.pdf', 'recovery.pdf', 'relocation.pdf', 'service.pdf',
         'concurrency.pdf', 'parallel.pdf', 'packing.pdf', 'writes.pdf',
         'replay.pdf', 'cross-store.pdf')
for name in new13:
    if not (HERE / 'figures' / name).exists():
        fail('missing 12-13 figure: ' + name)
    if name not in fig_refs and name[:-4] not in fig_refs:
        fail('12-13 figure not referenced by the document: ' + name)
    checks += 1
for name in kept:
    if not (HERE / 'figures' / name).exists():
        fail('missing keep-list figure: ' + name)
    if name not in fig_refs and name[:-4] not in fig_refs:
        fail('keep-list figure not referenced by the document: ' + name)
    checks += 1

# Structural facts that must be present.
for needle in ('Abstract', 'Introduction', 'Background and Design Principles',
               'Architecture', 'Resource Management', 'Implementation',
               'Experimental Evaluation', 'Related Work',
               'Limitations and Future Work', 'Conclusion', 'Data and Reproducibility'):
    if needle not in compact:
        fail('PDF misses: ' + needle)
flat = ' '.join(plain.split())
for needle in ('kernel NVMe-over-Fabrics', 'leased WAL extents',
               'page-cache acknowledgement', 'Valkey RDMA', 'FoundationDB',
               'not a durability-equivalence ranking', 'skip marker'):
    if needle not in flat:
        fail('required wording misses: ' + needle)
for bad in (r'\bUSD\b', r'\bspend\w*\b', r'\bbudget\w*\b', r'\bhost-hours?\b',
            r'\bper-dollar\b', r'\bdisk ack\b', r'\blaunch\w*\b',
            r'\bteardown\b', r'\boperator\b', r'\bPR\s*#?\d+',
            r'WindowOps', r'BriefAcademic'):
    if re.search(bad, compact, re.I):
        fail('forbidden term present: ' + bad)
if re.search(r'\bTable~\d|\bTable \d', compact):
    fail('PDF has a table cross-reference')

bib_keys = set(re.findall(r'@\w+\{([^,]+),', (HERE / 'references.bib').read_text()))
cite_keys = set()
for path in [HERE / 'main.tex'] + sorted(HERE.glob('sec-*.tex')) + sorted(HERE.glob('app-*.tex')):
    for group in re.findall(r'\\cite\{([^}]+)\}', path.read_text()):
        cite_keys.update(k.strip() for k in group.split(',') if k.strip())
if cite_keys - bib_keys:
    fail('cited keys missing from references.bib: ' + ', '.join(sorted(cite_keys - bib_keys)))
if bib_keys - cite_keys:
    fail('references.bib entries never cited: ' + ', '.join(sorted(bib_keys - cite_keys)))
checks += len(bib_keys)

print('OK: %d value checks, %d pages, %d figures' %
      (checks, pages, len(evidence['figures'])))
