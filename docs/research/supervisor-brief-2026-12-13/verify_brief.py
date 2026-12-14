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


def raw_value(spec):
    rows = read_csv(spec['file'])
    chosen = select(rows, spec)
    if spec.get('raw'):
        return chosen[0][spec['cols'][0]]
    cells = [float(row[col]) for row in chosen for col in spec['cols']]
    agg = spec.get('agg', 'first')
    return {'first': cells[0], 'min': min(cells), 'max': max(cells),
            'sum': sum(cells)}[agg]


def render(spec):
    if 'ratio' in spec:
        num, den = spec['ratio']
        return raw_value(num) / raw_value(den)
    if 'delta' in spec:
        num, den = spec['delta']
        return raw_value(num) / raw_value(den) - 1
    if 'diff' in spec:
        pos, neg = spec['diff']
        return raw_value(pos) - raw_value(neg)
    return raw_value(spec)


def show(spec, value):
    if spec.get('raw'):
        return str(value)
    value = value * spec.get('scale', 1)
    text = spec.get('fmt', '{:.1f}').format(value)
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
    'w.spend': '{:.2f}'.format(totals['spend_usd']),
    'par.cases': '{}'.format(totals['par_cases']),
    'par.paper_rows': '{}'.format(totals['par_paper_rows']),
    'par.replay_cells': '{}'.format(totals['par_replay_cells']),
    'par.spend': '{:.2f}'.format(totals['par_spend_usd']),
    'par.campaign_spend': '{:.2f}'.format(totals['campaign_spend_usd']),
    'par.campaign_cap': '{:.0f}'.format(totals['campaign_cap_usd']),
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
    for csv_name, digest in meta['plotted'].items():
        if sha(HERE / csv_name) != digest:
            fail('plotted data changed: ' + csv_name)
    checks += 1

# Superseded marker.
old = HERE.parent / 'supervisor-brief-2026-11-10' / 'SUPERSEDED.md'
if not old.exists():
    fail('older brief is not marked superseded')
old_text = old.read_text()
if '2026-12-13' not in old_text or 'Retained' not in old_text:
    fail('superseded marker does not name the new brief and retained claims')

# PDF: page count, undefined text, and every used macro value appears.
pdf = HERE / 'main.pdf'
info = subprocess.run(['pdfinfo', str(pdf)], capture_output=True, text=True, check=True).stdout
pages = int(re.search(r'^Pages:\s+(\d+)', info, re.M).group(1))
if not 15 <= pages <= 30:
    fail('unexpected page count %d' % pages)
plain = subprocess.run(['pdftotext', '-layout', str(pdf), '-'],
                       capture_output=True, text=True, check=True).stdout
compact = re.sub(r'[ \t]+', ' ', plain)
if 'Missing number' in plain or '??' in plain:
    fail('PDF has an unresolved macro or reference')

used = set()
for path in [HERE / 'main.tex'] + sorted(HERE.glob('section-*.tex')):
    used.update(re.findall(r'\\N\{([^}]+)\}', path.read_text()))
for key in sorted(used):
    if key not in macros:
        fail('used macro not defined: ' + key)
    value = macros[key].replace(',', '')
    if value not in compact.replace(',', '') and value not in compact:
        fail('macro value not found in PDF: %s = %s' % (key, macros[key]))
    checks += 1

# A few structural facts that must be present.
for needle in ('Fair benchmark method', 'Campaign B: the unrestricted case',
               'Where the gap comes from', 'Closable items and next work',
               'Fixes measured on GCP', 'The parallel regime',
               'Conclusions and next steps', 'Provenance and limits',
               '191 cells', 'USD 154.06'):
    if needle not in compact:
        fail('PDF misses: ' + needle)

print('OK: %d value checks, %d pages, %d figures' %
      (checks, pages, len(evidence['figures'])))
