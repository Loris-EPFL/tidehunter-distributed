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
        return raw_value(spec['ratio'][0]) / raw_value(spec['ratio'][1])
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

# Totals from the report.
total_line = [line for line in text if line.startswith('| total')][0]
if int(macros['w.cells']) != 191 or macros['w.spend'] != '154.06':
    fail('totals mismatch')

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
if not 15 <= pages <= 24:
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
               'Provenance and limits', '191 cells', 'USD 154.06'):
    if needle not in compact:
        fail('PDF misses: ' + needle)

print('OK: %d value checks, %d pages, %d figures' %
      (checks, pages, len(evidence['figures'])))
