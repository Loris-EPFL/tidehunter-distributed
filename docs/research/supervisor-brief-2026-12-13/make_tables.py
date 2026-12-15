#!/usr/bin/env python3
"""Generate numbers.tex, numbers-spec.json and the tab-*.tex files.

All measured values come from data/*.csv, extracted from the evidence reports by
build_fair_inputs.py. Each macro records its source file, row selector,
aggregation and format in numbers-spec.json; verify_brief.py recomputes it
without importing this module.
"""
import csv
import json
import re
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

HERE = Path(__file__).resolve().parent
DATA = HERE / 'data'

READ_B = [64, 512, 1024]


def rows(name):
    with (DATA / name).open(newline='') as handle:
        return list(csv.DictReader(handle))


def pick(table, where):
    return [r for r in table if all(str(r[k]) == str(v) for k, v in where.items())]


TABLES = {p.name: rows(p.name) for p in sorted(DATA.glob('*.csv'))}

SPECS = []


def clone(key, base, fmt=None, scale=None):
    base_spec = next(s for s in SPECS if s['key'] == base)
    spec = {k: v for k, v in base_spec.items() if k != 'key'}
    spec['key'] = key
    if fmt is not None:
        spec['fmt'] = fmt
    if scale is not None:
        spec['scale'] = scale
    spec.pop('group', None)
    SPECS.append(spec)
    return key


def _where(where, where_in):
    w = dict(where or {})
    wi = dict(where_in or {})
    return w, wi


def D(key, file, where=None, where_in=None, cols=None, agg='first',
      fmt='{:.1f}', group=False, scale=1, raw=False):
    w, wi = _where(where, where_in)
    spec = {'key': key, 'file': file, 'where': w, 'where_in': wi,
            'cols': cols, 'agg': agg, 'fmt': fmt}
    if group:
        spec['group'] = True
    if scale != 1:
        spec['scale'] = scale
    if raw:
        spec['raw'] = True
    SPECS.append(spec)
    return key


def SEL(where=None, where_in=None, cols=None, agg='first'):
    w, wi = _where(where, where_in)
    sel = {'where': w, 'where_in': wi, 'cols': cols, 'agg': agg}
    if 'file' in w:
        sel['file'] = w.pop('file')
    return sel


def PCT(key, file, control, arm, fmt='{:+.1f}', scale=1):
    spec = {'key': key, 'file': file, 'pct': {'control': control, 'arm': arm},
            'fmt': fmt}
    if scale != 1:
        spec['scale'] = scale
    SPECS.append(spec)
    return key


def RATIO_OF(key, file, num, den, fmt='{:.2f}'):
    spec = {'key': key, 'file': file, 'ratio_of': {'num': num, 'den': den},
            'fmt': fmt}
    SPECS.append(spec)
    return key


def DIFF(key, file, pos, neg, fmt='{:.1f}'):
    spec = {'key': key, 'file': file, 'diff': {'pos': pos, 'neg': neg},
            'fmt': fmt}
    SPECS.append(spec)
    return key


def COL_RATIO(key, file, where, where_in, num, den, agg='first', fmt='{:.2f}'):
    w, wi = _where(where, where_in)
    spec = {'key': key, 'file': file, 'where': w, 'where_in': wi,
            'num': num, 'den': den, 'agg': agg, 'fmt': fmt}
    SPECS.append(spec)
    return key


def raw_selector(file, sel):
    sel = dict(sel)
    file = sel.pop('file', file)
    chosen = pick(TABLES[file], sel.get('where', {}))
    for k, allowed in sel.get('where_in', {}).items():
        allowed = [str(a) for a in allowed]
        chosen = [r for r in chosen if r[k] in allowed]
    if not chosen:
        raise SystemExit('no row for selector %r in %s' % (sel, file))
    cells = [float(r[c]) for r in chosen for c in sel['cols']]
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
    raise SystemExit('bad agg ' + agg)


def render(spec):
    f = spec['file']
    if 'pct' in spec:
        c = raw_selector(f, spec['pct']['control'])
        a = raw_selector(f, spec['pct']['arm'])
        return (a / c - 1) * 100
    if 'ratio_of' in spec:
        n = raw_selector(f, spec['ratio_of']['num'])
        d = raw_selector(f, spec['ratio_of']['den'])
        return n / d
    if 'diff' in spec:
        p = raw_selector(f, spec['diff']['pos'])
        n = raw_selector(f, spec['diff']['neg'])
        return p - n
    chosen = pick(TABLES[f], spec.get('where', {}))
    for k, allowed in spec.get('where_in', {}).items():
        allowed = [str(a) for a in allowed]
        chosen = [r for r in chosen if r[k] in allowed]
    if not chosen:
        raise SystemExit('no row for %r in %s' % (spec.get('where'), f))
    if spec.get('raw'):
        return chosen[0][spec['cols'][0]]
    if 'num' in spec:
        vals = [float(r[spec['num']]) / float(r[spec['den']]) for r in chosen]
    else:
        vals = [float(r[c]) for r in chosen for c in spec['cols']]
    agg = spec.get('agg', 'first')
    if agg == 'first':
        return vals[0]
    if agg == 'min':
        return min(vals)
    if agg == 'max':
        return max(vals)
    if agg == 'sum':
        return sum(vals)
    if agg == 'mean':
        return sum(vals) / len(vals)
    raise SystemExit('bad agg ' + agg)


def fmt_half_up(value, fmt):
    m = re.fullmatch(r'\{([+]?):\.(\d+)f\}', fmt)
    if not m:
        return fmt.format(value)
    sign, digits = m.groups()
    q = Decimal(str(value)).quantize(Decimal(1).scaleb(-int(digits)),
                                     rounding=ROUND_HALF_UP)
    out = ('%.' + digits + 'f') % q
    if sign and q >= 0:
        out = '+' + out
    return out


def show(spec):
    value = render(spec)
    if spec.get('raw'):
        return str(value)
    value = value * spec.get('scale', 1)
    text = fmt_half_up(value, spec.get('fmt', '{:.1f}'))
    if spec.get('group'):
        head, sep, tail = text.partition('.')
        text = '{:,}'.format(int(head)) + sep + tail
    return text


# ------------------------------------------------------------------ Q1
D('q1.read_ratio_min', 'q1-rate.csv', {'workload': 'read-uniform'},
  {'b': READ_B}, ['ratio_o1', 'ratio_o2', 'ratio_o5'], 'min', '{:.2f}')
D('q1.read_ratio_max', 'q1-rate.csv', {'workload': 'read-uniform'},
  {'b': READ_B}, ['ratio_o1', 'ratio_o2', 'ratio_o5'], 'max', '{:.2f}')
D('q1.read8_ratio_min', 'q1-rate.csv', {'workload': 'read-uniform', 'b': 8192},
  None, ['ratio_o1', 'ratio_o2', 'ratio_o5'], 'min', '{:.2f}')
D('q1.read8_ratio_max', 'q1-rate.csv', {'workload': 'read-uniform', 'b': 8192},
  None, ['ratio_o1', 'ratio_o2', 'ratio_o5'], 'max', '{:.2f}')
D('q1.nat_read_p50_min', 'q1-latency.csv', {'workload': 'read-uniform'},
  {'b': READ_B}, ['nat_o1_p50', 'nat_o2_p50', 'nat_o5_p50'], 'min')
D('q1.nat_read_p50_max', 'q1-latency.csv', {'workload': 'read-uniform'},
  {'b': READ_B}, ['nat_o1_p50', 'nat_o2_p50', 'nat_o5_p50'], 'max')
D('q1.dist_read_p50_min', 'q1-latency.csv',
  {'workload': 'read-uniform'}, {'b': READ_B},
  ['dist_o1_p50', 'dist_o2_p50', 'dist_o5_p50'], 'min')
D('q1.dist_read_p50_max', 'q1-latency.csv',
  {'workload': 'read-uniform'}, {'b': READ_B},
  ['dist_o1_p50', 'dist_o2_p50', 'dist_o5_p50'], 'max')
D('q1.nat_read_p99_max', 'q1-latency.csv',
  None, {'workload': ['read-uniform', 'read-zipf']},
  ['nat_o1_p99', 'nat_o2_p99', 'nat_o5_p99'], 'max')
D('q1.dist_read_p99_min', 'q1-latency.csv',
  None, {'workload': ['read-uniform', 'read-zipf'], 'b': READ_B},
  ['dist_o1_p99', 'dist_o2_p99', 'dist_o5_p99'], 'min')
D('q1.dist_read_p99_max', 'q1-latency.csv',
  None, {'workload': ['read-uniform', 'read-zipf'], 'b': READ_B},
  ['dist_o1_p99', 'dist_o2_p99', 'dist_o5_p99'], 'max')
D('q1.dist_read_p99_2o_min', 'q1-latency.csv',
  None, {'workload': ['read-uniform', 'read-zipf'], 'b': READ_B},
  ['dist_o2_p99', 'dist_o5_p99'], 'min')
D('q1.dist_read_p99_2o_max', 'q1-latency.csv',
  None, {'workload': ['read-uniform', 'read-zipf'], 'b': READ_B},
  ['dist_o2_p99', 'dist_o5_p99'], 'max')
D('q1.dist_read_p99_1o_min', 'q1-latency.csv',
  None, {'workload': ['read-uniform', 'read-zipf'], 'b': READ_B},
  ['dist_o1_p99'], 'min')
D('q1.dist_read_p99_1o_max', 'q1-latency.csv',
  None, {'workload': ['read-uniform', 'read-zipf'], 'b': READ_B},
  ['dist_o1_p99'], 'max')
D('q1.nat_read8_p50_min', 'q1-latency.csv',
  {'workload': 'read-uniform', 'b': 8192}, None,
  ['nat_o1_p50', 'nat_o2_p50', 'nat_o5_p50'], 'min')
D('q1.nat_read8_p50_max', 'q1-latency.csv',
  {'workload': 'read-uniform', 'b': 8192}, None,
  ['nat_o1_p50', 'nat_o2_p50', 'nat_o5_p50'], 'max')
D('q1.dist_read8_p50_min', 'q1-latency.csv',
  {'workload': 'read-uniform', 'b': 8192}, None,
  ['dist_o1_p50', 'dist_o2_p50', 'dist_o5_p50'], 'min')
D('q1.dist_read8_p50_max', 'q1-latency.csv',
  {'workload': 'read-uniform', 'b': 8192}, None,
  ['dist_o1_p50', 'dist_o2_p50', 'dist_o5_p50'], 'max')
D('q1.nat_read8_p99_max', 'q1-latency.csv',
  {'workload': 'read-uniform', 'b': 8192}, None,
  ['nat_o1_p99', 'nat_o2_p99', 'nat_o5_p99'], 'max')
D('q1.dist_read8_p99_min', 'q1-latency.csv',
  {'workload': 'read-uniform', 'b': 8192}, None,
  ['dist_o1_p99', 'dist_o2_p99', 'dist_o5_p99'], 'min')
D('q1.dist_read8_p99_max', 'q1-latency.csv',
  {'workload': 'read-uniform', 'b': 8192}, None,
  ['dist_o1_p99', 'dist_o2_p99', 'dist_o5_p99'], 'max')
D('q1.put_ratio_min', 'q1-rate.csv', {'workload': 'put-new'}, None,
  ['ratio_o1', 'ratio_o2', 'ratio_o5'], 'min', '{:.2f}')
D('q1.put_ratio_max', 'q1-rate.csv', {'workload': 'put-new'}, None,
  ['ratio_o1', 'ratio_o2', 'ratio_o5'], 'max', '{:.2f}')
D('q1.nat_put_p50_max', 'q1-latency.csv', {'workload': 'put-new'},
  {'b': READ_B}, ['nat_o1_p50', 'nat_o2_p50', 'nat_o5_p50'], 'max')
D('q1.dist_put_p50_min', 'q1-latency.csv', {'workload': 'put-new'},
  {'b': READ_B}, ['dist_o1_p50', 'dist_o2_p50', 'dist_o5_p50'], 'min')
D('q1.dist_put_p50_max', 'q1-latency.csv', {'workload': 'put-new'},
  {'b': READ_B}, ['dist_o1_p50', 'dist_o2_p50', 'dist_o5_p50'], 'max')
D('q1.nat_put8_p50_min', 'q1-latency.csv',
  {'workload': 'put-new', 'b': 8192}, None,
  ['nat_o1_p50', 'nat_o2_p50', 'nat_o5_p50'], 'min')
D('q1.nat_put8_p50_max', 'q1-latency.csv',
  {'workload': 'put-new', 'b': 8192}, None,
  ['nat_o1_p50', 'nat_o2_p50', 'nat_o5_p50'], 'max')
D('q1.dist_put8_p50_min', 'q1-latency.csv',
  {'workload': 'put-new', 'b': 8192}, None,
  ['dist_o1_p50', 'dist_o2_p50', 'dist_o5_p50'], 'min')
D('q1.dist_put8_p50_max', 'q1-latency.csv',
  {'workload': 'put-new', 'b': 8192}, None,
  ['dist_o1_p50', 'dist_o2_p50', 'dist_o5_p50'], 'max')
D('q1.getmany_ratio_min', 'q1-rate.csv', {'workload': 'get_many-32'}, None,
  ['ratio_o1', 'ratio_o2', 'ratio_o5'], 'min', '{:.2f}')
D('q1.getmany_ratio_max', 'q1-rate.csv', {'workload': 'get_many-32'}, None,
  ['ratio_o1', 'ratio_o2', 'ratio_o5'], 'max', '{:.2f}')
D('q1.nat_getmany_p50_min', 'q1-latency.csv', {'workload': 'get_many-32'},
  None, ['nat_o1_p50', 'nat_o2_p50', 'nat_o5_p50'], 'min')
D('q1.nat_getmany_p50_max', 'q1-latency.csv', {'workload': 'get_many-32'},
  None, ['nat_o1_p50', 'nat_o2_p50', 'nat_o5_p50'], 'max')
D('q1.dist_getmany_p50_min', 'q1-latency.csv', {'workload': 'get_many-32'},
  None, ['dist_o1_p50', 'dist_o2_p50', 'dist_o5_p50'], 'min')
D('q1.dist_getmany_p50_max', 'q1-latency.csv', {'workload': 'get_many-32'},
  None, ['dist_o1_p50', 'dist_o2_p50', 'dist_o5_p50'], 'max')
D('q1.nat_getmany_p50_1k', 'q1-latency.csv',
  {'workload': 'get_many-32', 'b': 1024}, None, ['nat_o1_p50'], 'first')
D('q1.dist_getmany_p50_1k_o1', 'q1-latency.csv',
  {'workload': 'get_many-32', 'b': 1024}, None, ['dist_o1_p50'], 'first')
D('q1.dist_getmany_p50_1k_o5', 'q1-latency.csv',
  {'workload': 'get_many-32', 'b': 1024}, None, ['dist_o5_p50'], 'first')
D('q1.nat_getmany_calls_1k', 'q1-rate.csv',
  {'workload': 'get_many-32', 'b': 1024}, None, ['nat_o1'], 'first',
  group=True)
D('q1.dist_getmany_calls_1k_o1', 'q1-rate.csv',
  {'workload': 'get_many-32', 'b': 1024}, None, ['dist_o1'], 'first',
  group=True)
D('q1.dist_getmany_calls_1k_o3', 'q1-rate.csv',
  {'workload': 'get_many-32', 'b': 1024}, None, ['dist_o5'], 'first',
  group=True)

# ------------------------------------------------------------------ owner scaling
D('own.read_w2_min', 'owner-q1.csv', {'workload': 'read-uniform'},
  {'b': READ_B}, ['w2_w1'], 'min', '{:.2f}')
D('own.read_w2_max', 'owner-q1.csv', {'workload': 'read-uniform'},
  {'b': READ_B}, ['w2_w1'], 'max', '{:.2f}')
D('own.put_w2_min', 'owner-q1.csv', {'workload': 'put-new'}, {'b': READ_B},
  ['w2_w1'], 'min', '{:.2f}')
D('own.put_w2_max', 'owner-q1.csv', {'workload': 'put-new'}, {'b': READ_B},
  ['w2_w1'], 'max', '{:.2f}')
D('own.put_w3_min', 'owner-q1.csv', {'workload': 'put-new'}, {'b': READ_B},
  ['w3_w1'], 'min', '{:.2f}')
D('own.put_w3_max', 'owner-q1.csv', {'workload': 'put-new'}, {'b': READ_B},
  ['w3_w1'], 'max', '{:.2f}')
D('own.getmany_w3_min', 'owner-q1.csv', {'workload': 'get_many-32'},
  None, ['w3_w1'], 'min', '{:.2f}')
D('own.getmany_w3_max', 'owner-q1.csv', {'workload': 'get_many-32'},
  None, ['w3_w1'], 'max', '{:.2f}')
COL_RATIO('own.read_w3_of_w2_min', 'owner-q1.csv',
          {'workload': 'read-uniform'}, {'b': READ_B},
          'w3', 'w2', 'min', '{:.2f}')
COL_RATIO('own.read_w3_of_w2_max', 'owner-q1.csv',
          {'workload': 'read-uniform'}, {'b': READ_B},
          'w3', 'w2', 'max', '{:.2f}')
D('own.p50_w1', 'owner-q1.csv', {'workload': 'read-uniform', 'b': 1024}, None, ['w1_p50'], 'first')
D('own.p50_w2', 'owner-q1.csv', {'workload': 'read-uniform', 'b': 1024}, None, ['w2_p50'], 'first')
D('own.p50_w3', 'owner-q1.csv', {'workload': 'read-uniform', 'b': 1024}, None, ['w3_p50'], 'first')
D('own.w1_rate_1k', 'owner-q1.csv', {'workload': 'read-uniform', 'b': 1024}, None, ['w1'], 'first', group=True)
D('own.w2_rate_1k', 'owner-q1.csv', {'workload': 'read-uniform', 'b': 1024}, None, ['w2'], 'first', group=True)
D('own.w3_rate_1k', 'owner-q1.csv', {'workload': 'read-uniform', 'b': 1024}, None, ['w3'], 'first', group=True)
D('own.peak_w1', 'owner-memory.csv', {'owners': 1}, None, ['peak_high_gib'], 'first', '{:.2f}')
D('own.peak_w2', 'owner-memory.csv', {'owners': 2}, None, ['peak_high_gib'], 'first', '{:.2f}')
D('own.peak_w3_low', 'owner-memory.csv', {'owners': 5}, None, ['peak_low_gib'], 'first', '{:.2f}')
D('own.peak_w3_high', 'owner-memory.csv', {'owners': 5}, None, ['peak_high_gib'], 'first', '{:.2f}')
D('own.dev_w1_min', 'owner-memory.csv', {'owners': 1}, None, ['dev_low'], 'first', '{:.3f}')
D('own.dev_w1_max', 'owner-memory.csv', {'owners': 1}, None, ['dev_high'], 'first', '{:.3f}')
D('own.peak8_w1', 'owner-memory.csv', {'owners': 1}, None, ['peak8_low_gib'], 'first', '{:.2f}')
D('own.peak8_w2', 'owner-memory.csv', {'owners': 2}, None, ['peak8_low_gib'], 'first', '{:.2f}')
D('own.peak8_w3', 'owner-memory.csv', {'owners': 5}, None, ['peak8_low_gib'], 'first', '{:.2f}')
D('own.q6_w3_w1_min', 'owner-q6.csv', None, None, ['w3_w1'], 'min', '{:.2f}')
D('own.q6_w3_w1_max', 'owner-q6.csv', None, None, ['w3_w1'], 'max', '{:.2f}')
D('own.q6_commit_w1_min', 'owner-q6.csv', None, None, ['w1_commit_p50'], 'min')
D('own.q6_commit_w1_max', 'owner-q6.csv', None, None, ['w1_commit_p50'], 'max')
D('own.q6_commit_w3_min', 'owner-q6.csv', None, None, ['w3_commit_p50'], 'min')
D('own.q6_commit_w3_max', 'owner-q6.csv', None, None, ['w3_commit_p50'], 'max')

# ------------------------------------------------------------------ preload / memory
D('pre.keys', 'preload.csv', {'value_b': 64}, None, ['keys'], 'first',
  '{:.0f}', group=True)
D('pre.keys8', 'preload.csv', {'value_b': 8192}, None, ['keys'], 'first',
  '{:.0f}', group=True)
D('pre.lease', 'preload.csv', {'value_b': 64}, None, ['leased_gib'], 'first',
  '{:.2f}')
D('pre.frame', 'preload.csv', {'value_b': 64}, None, ['frame_bytes'], 'first',
  '{:.0f}', group=True)
D('pre.frame8', 'preload.csv', {'value_b': 8192}, None, ['frame_bytes'], 'first',
  '{:.0f}', group=True)
D('pre.payload_min', 'preload.csv', {'window': 'W1'}, None, ['payload_gib'], 'min', '{:.2f}')
D('pre.payload_max', 'preload.csv', {'window': 'W1'}, None, ['payload_gib'], 'max', '{:.2f}')
D('pre.nat_logical_64', 'preload.csv', {'value_b': 64}, None, ['payload_gib'], 'first', '{:.0f}')

# ------------------------------------------------------------------ decomposition and floors
G = 'gap-decomposition.csv'
D('gap.read_api_1o', G, {'op': 'read-uniform', 'value_b': 64, 'owners': 1}, None, ['api_mean'], 'first', '{:.1f}')
D('gap.read_cq_1o', G, {'op': 'read-uniform', 'value_b': 64, 'owners': 1}, None, ['cq_us'], 'first', '{:.1f}')
D('gap.read_engine_1o', G, {'op': 'read-uniform', 'value_b': 64, 'owners': 1}, None, ['engine_us'], 'first', '{:.1f}')
D('gap.read_api_5o', G, {'op': 'read-uniform', 'value_b': 64, 'owners': 5}, None, ['api_mean'], 'first', '{:.1f}')
D('gap.read_cq_5o', G, {'op': 'read-uniform', 'value_b': 64, 'owners': 5}, None, ['cq_us'], 'first', '{:.1f}')
D('gap.read_engine_5o', G, {'op': 'read-uniform', 'value_b': 64, 'owners': 5}, None, ['engine_us'], 'first', '{:.1f}')
D('gap.read_client_5o', G, {'op': 'read-uniform', 'value_b': 64, 'owners': 5}, None, ['client_us'], 'first', '{:.1f}')
D('gap.read8_api', G, {'op': 'read-uniform', 'value_b': 8192, 'owners': 5}, None, ['api_mean'], 'first', '{:.1f}')
D('gap.read8_cq', G, {'op': 'read-uniform', 'value_b': 8192, 'owners': 5}, None, ['cq_us'], 'first', '{:.1f}')
D('gap.read8_engine', G, {'op': 'read-uniform', 'value_b': 8192, 'owners': 5}, None, ['engine_us'], 'first', '{:.1f}')
D('gap.put_api', G, {'op': 'put-new', 'value_b': 64, 'owners': 1}, None, ['api_mean'], 'first', '{:.1f}')
D('gap.put_cq', G, {'op': 'put-new', 'value_b': 64, 'owners': 1}, None, ['cq_us'], 'first', '{:.1f}')
D('gap.put_engine', G, {'op': 'put-new', 'value_b': 64, 'owners': 1}, None, ['engine_us'], 'first', '{:.1f}')
D('gap.put_api_5o', G, {'op': 'put-new', 'value_b': 64, 'owners': 5}, None, ['api_mean'], 'first', '{:.1f}')
D('gap.put_cq_5o', G, {'op': 'put-new', 'value_b': 64, 'owners': 5}, None, ['cq_us'], 'first', '{:.1f}')
D('gap.put_engine_5o', G, {'op': 'put-new', 'value_b': 64, 'owners': 5}, None, ['engine_us'], 'first', '{:.1f}')
D('gap.gm_api_1o', G, {'op': 'get_many-32', 'value_b': 64, 'owners': 1}, None, ['api_mean'], 'first', '{:.1f}')
D('gap.gm_cq_1o', G, {'op': 'get_many-32', 'value_b': 64, 'owners': 1}, None, ['cq_us'], 'first', '{:.1f}')
D('gap.gm_engine_1o', G, {'op': 'get_many-32', 'value_b': 64, 'owners': 1}, None, ['engine_us'], 'first', '{:.1f}')
D('gap.gm_api_5o', G, {'op': 'get_many-32', 'value_b': 64, 'owners': 5}, None, ['api_mean'], 'first', '{:.1f}')
D('gap.gm_cq_5o', G, {'op': 'get_many-32', 'value_b': 64, 'owners': 5}, None, ['cq_us'], 'first', '{:.1f}')
D('gap.gm_engine_5o', G, {'op': 'get_many-32', 'value_b': 64, 'owners': 5}, None, ['engine_us'], 'first', '{:.1f}')
D('gap.q6_api', G, {'op': 'q6-get', 'value_b': 1024, 'owners': 1}, None, ['api_mean'], 'first', '{:.1f}')
D('gap.q6_cq', G, {'op': 'q6-get', 'value_b': 1024, 'owners': 1}, None, ['cq_us'], 'first', '{:.1f}')
D('gap.q6_engine', G, {'op': 'q6-get', 'value_b': 1024, 'owners': 1}, None, ['engine_us'], 'first', '{:.1f}')
D('gap.nat_read', G, {'op': 'read-uniform', 'value_b': 64, 'owners': 5}, None, ['native_api'], 'first', '{:.2f}')
D('gap.nat_read8', G, {'op': 'read-uniform', 'value_b': 8192, 'owners': 5}, None, ['native_api'], 'first', '{:.2f}')
D('gap.nat_put', G, {'op': 'put-new', 'value_b': 64, 'owners': 1}, None, ['native_api'], 'first', '{:.2f}')
D('gap.nat_gm', G, {'op': 'get_many-32', 'value_b': 64, 'owners': 1}, None, ['native_api'], 'first', '{:.2f}')
D('gap.nat_q6', G, {'op': 'q6-get', 'value_b': 1024, 'owners': 1}, None, ['native_api'], 'first', '{:.2f}')
D('gap.coord_put', G, {'op': 'put-new', 'value_b': 64, 'owners': 1}, None, ['coord_cpu_us'], 'first', '{:.1f}')
D('gap.owner_put', G, {'op': 'put-new', 'value_b': 64, 'owners': 1}, None, ['owner_cpu_us'], 'first', '{:.1f}')
DIFF('gap.nat_client', G,
     SEL({'op': 'read-uniform', 'value_b': 64, 'owners': 5}, cols=['native_wall']),
     SEL({'op': 'read-uniform', 'value_b': 64, 'owners': 5}, cols=['native_api']),
     '{:.1f}')
RATIO_OF('gap.ratio_read_1o', G,
         SEL({'op': 'read-uniform', 'value_b': 64, 'owners': 1}, cols=['api_mean']),
         SEL({'op': 'read-uniform', 'value_b': 64, 'owners': 1}, cols=['native_api']),
         '{:.1f}')
RATIO_OF('gap.ratio_read_5o', G,
         SEL({'op': 'read-uniform', 'value_b': 64, 'owners': 5}, cols=['api_mean']),
         SEL({'op': 'read-uniform', 'value_b': 64, 'owners': 5}, cols=['native_api']),
         '{:.1f}')
RATIO_OF('gap.ratio_put', G,
         SEL({'op': 'put-new', 'value_b': 64, 'owners': 1}, cols=['api_mean']),
         SEL({'op': 'put-new', 'value_b': 64, 'owners': 1}, cols=['native_api']),
         '{:.1f}')
RATIO_OF('gap.ratio_gm', G,
         SEL({'op': 'get_many-32', 'value_b': 64, 'owners': 1}, cols=['api_mean']),
         SEL({'op': 'get_many-32', 'value_b': 64, 'owners': 1}, cols=['native_api']),
         '{:.1f}')
D('gap.verbs_read', 'floors.csv', {'metric': 'rdma_read'}, None, ['typical_us'], 'first', '{:.2f}')
D('gap.verbs_read_p99', 'floors.csv', {'metric': 'rdma_read'}, None, ['p99_us'], 'first', '{:.2f}')
D('gap.verbs_send', 'floors.csv', {'metric': 'rdma_send'}, None, ['typical_us'], 'first', '{:.2f}')
D('gap.verbs_send_p99', 'floors.csv', {'metric': 'rdma_send'}, None, ['p99_us'], 'first', '{:.2f}')

F = 'gcp-floors.csv'
D('fix.floor_read_qd1_int_p50', F, {'pattern': 'read', 'mode': 'interrupt', 'qd': 1}, None, ['p50_r1'], 'first')
D('fix.floor_read_qd1_poll_p50_lo', F, {'pattern': 'read', 'mode': 'polled', 'qd': 1}, None, ['p50_r1', 'p50_r2'], 'min')
D('fix.floor_read_qd1_poll_p50_hi', F, {'pattern': 'read', 'mode': 'polled', 'qd': 1}, None, ['p50_r1', 'p50_r2'], 'max')
D('fix.floor_read_qd1_int_iops_lo', F, {'pattern': 'read', 'mode': 'interrupt', 'qd': 1}, None, ['iops_r1', 'iops_r2'], 'min', group=True)
D('fix.floor_read_qd1_int_iops_hi', F, {'pattern': 'read', 'mode': 'interrupt', 'qd': 1}, None, ['iops_r1', 'iops_r2'], 'max', group=True)
D('fix.floor_read_qd1_poll_iops_lo', F, {'pattern': 'read', 'mode': 'polled', 'qd': 1}, None, ['iops_r1', 'iops_r2'], 'min', group=True)
D('fix.floor_read_qd1_poll_iops_hi', F, {'pattern': 'read', 'mode': 'polled', 'qd': 1}, None, ['iops_r1', 'iops_r2'], 'max', group=True)
D('fix.floor_read_ceiling_lo', F, None,
  {'pattern': ['read'], 'mode': ['interrupt', 'polled'], 'qd': [4, 16]},
  ['iops_r1', 'iops_r2'], 'min', group=True)
D('fix.floor_read_ceiling_hi', F, None,
  {'pattern': ['read'], 'mode': ['interrupt', 'polled'], 'qd': [4, 16]},
  ['iops_r1', 'iops_r2'], 'max', group=True)
D('fix.floor_write_qd1_int_p50_lo', F, {'pattern': 'write', 'mode': 'interrupt', 'qd': 1}, None, ['p50_r1', 'p50_r2'], 'min')
D('fix.floor_write_qd1_int_p50_hi', F, {'pattern': 'write', 'mode': 'interrupt', 'qd': 1}, None, ['p50_r1', 'p50_r2'], 'max')
D('fix.floor_write_qd1_poll_p50', F, {'pattern': 'write', 'mode': 'polled', 'qd': 1}, None, ['p50_r2'], 'first')
T = 'gcp-trace.csv'
D('fix.trace_host_int_lo', T, {'mode': 'interrupt'}, {'rep': ['r1', 'r2']}, ['host_mean'], 'min')
D('fix.trace_host_int_hi', T, {'mode': 'interrupt'}, {'rep': ['r1', 'r2']}, ['host_mean'], 'max')
D('fix.trace_host_poll_lo', T, {'mode': 'polled'}, {'rep': ['r1', 'r2']}, ['host_mean'], 'min')
D('fix.trace_host_poll_hi', T, {'mode': 'polled'}, {'rep': ['r1', 'r2']}, ['host_mean'], 'max')
D('fix.trace_target_lo', T, {'mode': 'interrupt'}, {'rep': ['r1', 'r2']}, ['target_mean'], 'min', '{:.2f}')
D('fix.trace_target_hi', T, {'mode': 'interrupt'}, {'rep': ['r1', 'r2']}, ['target_mean'], 'max', '{:.2f}')
D('fix.diag_read_p50_int', 'gcp-poll-diag1.csv', {'cell': 'read 1 KiB c1'}, None, ['int_p50'], 'first')
D('fix.diag_poll_read_p50', 'gcp-poll-diag1.csv', {'cell': 'read 1 KiB c1'}, None, ['poll_p50'], 'first')
D('fix.diag_put_p50_int', 'gcp-poll-diag1.csv', {'cell': 'put 1 KiB c1'}, None, ['int_p50'], 'first')
DIFF('fix.read_engine_int', 'gcp-poll-diag1.csv',
     SEL({'file': 'gcp-poll-diag1.csv', 'cell': 'read 1 KiB c1'}, cols=['int_p50']),
     SEL({'file': 'gcp-floors.csv', 'pattern': 'read', 'mode': 'interrupt', 'qd': 1}, cols=['p50_r1']), '{:.1f}')
DIFF('fix.read_residual_lo', 'gcp-poll-diag1.csv',
     SEL({'file': 'gcp-poll-diag1.csv', 'cell': 'read 1 KiB c1'}, cols=['poll_p50']),
     SEL({'file': 'gcp-floors.csv', 'pattern': 'read', 'mode': 'polled', 'qd': 1}, cols=['p50_r2']), '{:.1f}')
DIFF('fix.read_residual_hi', 'gcp-poll-diag1.csv',
     SEL({'file': 'gcp-poll-diag1.csv', 'cell': 'read 1 KiB c1'}, cols=['poll_p50']),
     SEL({'file': 'gcp-floors.csv', 'pattern': 'read', 'mode': 'polled', 'qd': 1}, cols=['p50_r1']), '{:.1f}')
DIFF('fix.put_engine_int', 'gcp-poll-diag1.csv',
     SEL({'file': 'gcp-poll-diag1.csv', 'cell': 'put 1 KiB c1'}, cols=['int_p50']),
     SEL({'file': 'gcp-floors.csv', 'pattern': 'write', 'mode': 'interrupt', 'qd': 1}, cols=['p50_r2']), '{:.1f}')

# ------------------------------------------------------------------ polling / publication / spin
P3 = 'gcp-poll-3r.csv'
D('fix.poll_read_int', P3, {'cell': 'read 1 KiB c1', 'arm': 'interrupt'}, None, ['rate_mean'], 'first', group=True)
D('fix.poll_read_int_min', P3, {'cell': 'read 1 KiB c1', 'arm': 'interrupt'}, None, ['rate_min'], 'first', group=True)
D('fix.poll_read_int_max', P3, {'cell': 'read 1 KiB c1', 'arm': 'interrupt'}, None, ['rate_max'], 'first', group=True)
D('fix.poll_read_poll', P3, {'cell': 'read 1 KiB c1', 'arm': 'live_poll_queues 2'}, None, ['rate_mean'], 'first', group=True)
D('fix.poll_read_poll_min', P3, {'cell': 'read 1 KiB c1', 'arm': 'live_poll_queues 2'}, None, ['rate_min'], 'first', group=True)
D('fix.poll_read_poll_max', P3, {'cell': 'read 1 KiB c1', 'arm': 'live_poll_queues 2'}, None, ['rate_max'], 'first', group=True)
D('fix.poll_read_p50_int', P3, {'cell': 'read 1 KiB c1', 'arm': 'interrupt'}, None, ['p50'], 'first')
D('fix.poll_read_p50_poll', P3, {'cell': 'read 1 KiB c1', 'arm': 'live_poll_queues 2'}, None, ['p50'], 'first')
D('fix.poll_read_p99_int', P3, {'cell': 'read 1 KiB c1', 'arm': 'interrupt'}, None, ['p99'], 'first')
D('fix.poll_read_p99_poll', P3, {'cell': 'read 1 KiB c1', 'arm': 'live_poll_queues 2'}, None, ['p99'], 'first')
D('fix.poll_read_p999_int', P3, {'cell': 'read 1 KiB c1', 'arm': 'interrupt'}, None, ['p999'], 'first')
D('fix.poll_read_p999_poll', P3, {'cell': 'read 1 KiB c1', 'arm': 'live_poll_queues 2'}, None, ['p999'], 'first')
D('fix.poll_read_nat', P3, {'cell': 'read 1 KiB c1', 'arm': 'native'}, None, ['rate_mean'], 'first', group=True)
D('fix.poll_read_nat_p50', P3, {'cell': 'read 1 KiB c1', 'arm': 'native'}, None, ['p50'], 'first')
PCT('fix.poll_read_gain', P3,
    SEL({'cell': 'read 1 KiB c1', 'arm': 'interrupt'}, cols=['rate_mean']),
    SEL({'cell': 'read 1 KiB c1', 'arm': 'live_poll_queues 2'}, cols=['rate_mean']),
    '{:+.1f}')
D('fix.poll_gm_int', P3, {'cell': 'get_many-32, 64 B, c1', 'arm': 'interrupt'}, None, ['rate_mean'], 'first', group=True)
D('fix.poll_gm_int_min', P3, {'cell': 'get_many-32, 64 B, c1', 'arm': 'interrupt'}, None, ['rate_min'], 'first', group=True)
D('fix.poll_gm_int_max', P3, {'cell': 'get_many-32, 64 B, c1', 'arm': 'interrupt'}, None, ['rate_max'], 'first', group=True)
D('fix.poll_gm_poll', P3, {'cell': 'get_many-32, 64 B, c1', 'arm': 'live_poll_queues 4'}, None, ['rate_mean'], 'first', group=True)
D('fix.poll_gm_poll_min', P3, {'cell': 'get_many-32, 64 B, c1', 'arm': 'live_poll_queues 4'}, None, ['rate_min'], 'first', group=True)
D('fix.poll_gm_poll_max', P3, {'cell': 'get_many-32, 64 B, c1', 'arm': 'live_poll_queues 4'}, None, ['rate_max'], 'first', group=True)
D('fix.poll_gm_p50_int', P3, {'cell': 'get_many-32, 64 B, c1', 'arm': 'interrupt'}, None, ['p50'], 'first')
D('fix.poll_gm_p50_poll', P3, {'cell': 'get_many-32, 64 B, c1', 'arm': 'live_poll_queues 4'}, None, ['p50'], 'first')
D('fix.poll_gm_p99_int', P3, {'cell': 'get_many-32, 64 B, c1', 'arm': 'interrupt'}, None, ['p99'], 'first')
D('fix.poll_gm_p99_poll', P3, {'cell': 'get_many-32, 64 B, c1', 'arm': 'live_poll_queues 4'}, None, ['p99'], 'first')
D('fix.poll_gm_nat', P3, {'cell': 'get_many-32, 64 B, c1', 'arm': 'native'}, None, ['rate_mean'], 'first', group=True)
PCT('fix.poll_gm_gain', P3,
    SEL({'cell': 'get_many-32, 64 B, c1', 'arm': 'interrupt'}, cols=['rate_mean']),
    SEL({'cell': 'get_many-32, 64 B, c1', 'arm': 'live_poll_queues 4'}, cols=['rate_mean']),
    '{:+.1f}')
# diag1 c16 poll pairs
PD = 'gcp-poll-diag1.csv'
D('fix.xdiag_read16_int_p50', PD, {'cell': 'read 1 KiB c16'}, None, ['int_p50'], 'first')
D('fix.xdiag_read16_poll_p50', PD, {'cell': 'read 1 KiB c16'}, None, ['poll_p50'], 'first')
D('fix.xdiag_read16_int_p99', PD, {'cell': 'read 1 KiB c16'}, None, ['int_p99'], 'first')
D('fix.xdiag_read16_poll_p99', PD, {'cell': 'read 1 KiB c16'}, None, ['poll_p99'], 'first')
D('fix.xdiag_read16_int_rate', PD, {'cell': 'read 1 KiB c16'}, None, ['int_rate'], 'first', group=True)
D('fix.xdiag_read16_poll_rate', PD, {'cell': 'read 1 KiB c16'}, None, ['poll_rate'], 'first', group=True)
D('fix.xdiag_put16_int_p50', PD, {'cell': 'put 1 KiB c16'}, None, ['int_p50'], 'first')
D('fix.xdiag_put16_poll_p50', PD, {'cell': 'put 1 KiB c16'}, None, ['poll_p50'], 'first')
D('fix.xdiag_put16_int_p99', PD, {'cell': 'put 1 KiB c16'}, None, ['int_p99'], 'first')
D('fix.xdiag_put16_poll_p99', PD, {'cell': 'put 1 KiB c16'}, None, ['poll_p99'], 'first')
D('fix.xdiag_put16_int_rate', PD, {'cell': 'put 1 KiB c16'}, None, ['int_rate'], 'first', group=True)
D('fix.xdiag_put16_poll_rate', PD, {'cell': 'put 1 KiB c16'}, None, ['poll_rate'], 'first', group=True)
D('fix.xdiag_gm16_int_p50', PD, {'cell': 'get_many-32 c16'}, None, ['int_p50'], 'first')
D('fix.xdiag_gm16_poll_p50', PD, {'cell': 'get_many-32 c16'}, None, ['poll_p50'], 'first')
D('fix.xdiag_gm16_int_rate', PD, {'cell': 'get_many-32 c16'}, None, ['int_rate'], 'first', group=True)
D('fix.xdiag_gm16_poll_rate', PD, {'cell': 'get_many-32 c16'}, None, ['poll_rate'], 'first', group=True)
PUB = 'gcp-pub.csv'
D('fix.pub_serial', PUB, {'arm': 'serial publication'}, None, ['rate_mean'], 'first', group=True)
D('fix.pub_serial_min', PUB, {'arm': 'serial publication'}, None, ['rate_min'], 'first', group=True)
D('fix.pub_serial_max', PUB, {'arm': 'serial publication'}, None, ['rate_max'], 'first', group=True)
D('fix.pub_parallel', PUB, {'arm': 'parallel publication'}, None, ['rate_mean'], 'first', group=True)
D('fix.pub_parallel_min', PUB, {'arm': 'parallel publication'}, None, ['rate_min'], 'first', group=True)
D('fix.pub_parallel_max', PUB, {'arm': 'parallel publication'}, None, ['rate_max'], 'first', group=True)
D('fix.pub_p50_serial', PUB, {'arm': 'serial publication'}, None, ['p50'], 'first')
D('fix.pub_p50_parallel', PUB, {'arm': 'parallel publication'}, None, ['p50'], 'first')
D('fix.pub_p99_serial', PUB, {'arm': 'serial publication'}, None, ['p99'], 'first')
D('fix.pub_p99_parallel', PUB, {'arm': 'parallel publication'}, None, ['p99'], 'first')
D('fix.pub_nat', PUB, {'arm': 'native'}, None, ['rate_mean'], 'first', group=True)
D('fix.pub_nat_min', PUB, {'arm': 'native'}, None, ['rate_min'], 'first', group=True)
D('fix.pub_nat_max', PUB, {'arm': 'native'}, None, ['rate_max'], 'first', group=True)
PCT('fix.pub_gain', PUB,
    SEL({'arm': 'serial publication'}, cols=['rate_mean']),
    SEL({'arm': 'parallel publication'}, cols=['rate_mean']), '{:+.1f}')
RATIO_OF('fix.pub_nat_ratio', PUB,
         SEL({'arm': 'native'}, cols=['rate_mean']),
         SEL({'arm': 'parallel publication'}, cols=['rate_mean']), '{:.2f}')
Q5B = 'gcp-q5b-c16.csv'
D('fix.q5b_serial', Q5B, {'arm': 'serial publication'}, None, ['batches_s'], 'first', group=True)
D('fix.q5b_parallel', Q5B, {'arm': 'parallel publication'}, None, ['batches_s'], 'first', group=True)
D('fix.q5b_serial_p50', Q5B, {'arm': 'serial publication'}, None, ['p50'], 'first', group=True)
D('fix.q5b_parallel_p50', Q5B, {'arm': 'parallel publication'}, None, ['p50'], 'first', group=True)
D('fix.q5b_serial_p99', Q5B, {'arm': 'serial publication'}, None, ['p99'], 'first', group=True)
D('fix.q5b_parallel_p99', Q5B, {'arm': 'parallel publication'}, None, ['p99'], 'first', group=True)
D('fix.q5b_nat', Q5B, {'arm': 'native'}, None, ['batches_s'], 'first', group=True)
PCT('fix.pub16_gain', Q5B,
    SEL({'arm': 'serial publication'}, cols=['batches_s']),
    SEL({'arm': 'parallel publication'}, cols=['batches_s']), '{:+.1f}')
SP = 'gcp-spin.csv'
D('fix.spin_control', SP, {'arm': 'control (live_poll_queues 0)'}, None, ['rate_mean'], 'first', group=True)
D('fix.spin_control_min', SP, {'arm': 'control (live_poll_queues 0)'}, None, ['rate_min'], 'first', group=True)
D('fix.spin_control_max', SP, {'arm': 'control (live_poll_queues 0)'}, None, ['rate_max'], 'first', group=True)
D('fix.spin_arm', SP, {'arm': 'inbox_spin_us 20, ack_spin_us 0'}, None, ['rate_mean'], 'first', group=True)
D('fix.spin_arm_min', SP, {'arm': 'inbox_spin_us 20, ack_spin_us 0'}, None, ['rate_min'], 'first', group=True)
D('fix.spin_arm_max', SP, {'arm': 'inbox_spin_us 20, ack_spin_us 0'}, None, ['rate_max'], 'first', group=True)
D('fix.spin_p50_control', SP, {'arm': 'control (live_poll_queues 0)'}, None, ['p50'], 'first')
D('fix.spin_p50_arm', SP, {'arm': 'inbox_spin_us 20, ack_spin_us 0'}, None, ['p50'], 'first')
D('fix.spin_p99_control', SP, {'arm': 'control (live_poll_queues 0)'}, None, ['p99'], 'first')
D('fix.spin_p99_arm', SP, {'arm': 'inbox_spin_us 20, ack_spin_us 0'}, None, ['p99'], 'first')
D('fix.spin_nat', SP, {'arm': 'native'}, None, ['rate_mean'], 'first', group=True)
PCT('fix.spin_gain', SP,
    SEL({'arm': 'control (live_poll_queues 0)'}, cols=['rate_mean']),
    SEL({'arm': 'inbox_spin_us 20, ack_spin_us 0'}, cols=['rate_mean']),
    '{:+.1f}')
SC = 'gcp-spin-cpu.csv'
D('fix.spin_cpu_control', SC, {'arm': 'control, live_poll_queues 0'}, None, ['cpu_mean'], 'first', '{:.1f}')
D('fix.spin_cpu_arm', SC, {'arm': 'inbox_spin_us 20'}, None, ['cpu_mean'], 'first', '{:.1f}')

# ------------------------------------------------------------------ pack
PP = 'pack-pairs.csv'


def pp(cell, arm, window='W1'):
    return pick(TABLES[PP], {'cell': cell, 'arm': arm, 'window': window})[0]


for cell, arm, key, col, fmt, grp in (
        ('Q1 64 B', 'off', 'pack.lease_off_64', 'lease_amp', '{:.2f}', False),
        ('Q1 64 B', 'pack', 'pack.lease_on_64', 'lease_amp', '{:.2f}', False),
        ('Q1 64 B', 'off', 'pack.ssd_off_64', 'device_per_payload', '{:.2f}', False),
        ('Q1 64 B', 'pack', 'pack.ssd_on_64', 'device_per_payload', '{:.2f}', False),
        ('Q1 64 B', 'pack', 'pack.ns_on_64', 'page_bytes_per_payload', '{:.1f}', False),
        ('Q1 1 KiB', 'off', 'pack.lease_off_1k', 'lease_amp', '{:.2f}', False),
        ('Q1 1 KiB', 'pack', 'pack.lease_on_1k', 'lease_amp', '{:.2f}', False),
        ('Q1 1 KiB', 'off', 'pack.ssd_off_1k', 'device_per_payload', '{:.2f}', False),
        ('Q1 1 KiB', 'pack', 'pack.ssd_on_1k', 'device_per_payload', '{:.2f}', False),
        ('Q1 1 KiB', 'pack', 'pack.ns_on_1k', 'page_bytes_per_payload', '{:.2f}', False),
        ('Q1 64 B', 'off', 'pack.peak_off_64', 'owner_peak_GiB', '{:.2f}', False),
        ('Q1 64 B', 'pack', 'pack.peak_on_64', 'owner_peak_GiB', '{:.2f}', False),
        ('Q1 1 KiB', 'off', 'pack.peak_off_1k', 'owner_peak_GiB', '{:.2f}', False),
        ('Q1 1 KiB', 'pack', 'pack.peak_on_1k', 'owner_peak_GiB', '{:.2f}', False),
        ('Q1 1 KiB', 'off', 'pack.ops_off_1k', 'ops_per_s', '{:.1f}', True),
        ('Q1 1 KiB', 'pack', 'pack.ops_on_1k', 'ops_per_s', '{:.1f}', True),
        ('Q1 64 B', 'off', 'pack.ops_off_64', 'ops_per_s', '{:.1f}', True),
        ('Q1 64 B', 'pack', 'pack.ops_on_64', 'ops_per_s', '{:.1f}', True),
        ('Q1 64 B', 'off', 'pack.pad_off_64', 'padding_pct', '{:.1f}', False),
        ('Q1 1 KiB', 'off', 'pack.pad_off_1k', 'padding_pct', '{:.1f}', False),
        ('Q1 64 B', 'off', 'pack.frame_amp_64', 'frame_amp', '{:.2f}', False),
        ('Q1 1 KiB', 'pack', 'pack.frame_amp_1k', 'frame_amp', '{:.2f}', False),
        ('Q2 10k', 'off', 'pack.rej_off_10k', 'rejected', '{:.0f}', False),
        ('Q2 10k', 'pack', 'pack.rej_on_10k', 'rejected', '{:.0f}', False),
        ('Q2 10k', 'pack', 'pack.ovl_10k', 'overlap_pct', '{:.1f}', False),
        ('Q2 50k', 'pack', 'pack.ovl_50k', 'overlap_pct', '{:.1f}', False),
        ('Q2 100k', 'pack', 'pack.ovl_100k', 'overlap_pct', '{:.1f}', False),
        ('Q2 100k', 'off', 'pack.ops_off_100k', 'ops_per_s', '{:.1f}', True),
        ('Q2 100k', 'pack', 'pack.ops_on_100k', 'ops_per_s', '{:.1f}', True),
        ('Q2 100k', 'off', 'pack.rej_off_100k', 'rejected', '{:.0f}', True),
        ('Q2 100k', 'pack', 'pack.rej_on_100k', 'rejected', '{:.0f}', True),
        ('Q1 64 B', 'off', 'pack.w3.lease_off_64', 'lease_amp', '{:.2f}', False),
        ('Q1 64 B', 'pack', 'pack.w3.lease_on_64', 'lease_amp', '{:.2f}', False),
        ('Q1 64 B', 'off', 'pack.w3.ssd_off_64', 'device_per_payload', '{:.2f}', False),
        ('Q1 64 B', 'pack', 'pack.w3.ssd_on_64', 'device_per_payload', '{:.2f}', False),
        ('Q1 64 B', 'off', 'pack.w3.peak_off_64', 'owner_peak_GiB', '{:.2f}', False),
        ('Q1 64 B', 'pack', 'pack.w3.peak_on_64', 'owner_peak_GiB', '{:.2f}', False),
        ('Q1 64 B', 'off', 'pack.w3.ops_off_64', 'ops_per_s', '{:.1f}', True),
        ('Q1 64 B', 'pack', 'pack.w3.ops_on_64', 'ops_per_s', '{:.1f}', True),
        ('Q1 1 KiB', 'off', 'pack.w3.ops_off_1k', 'ops_per_s', '{:.1f}', True),
        ('Q1 1 KiB', 'pack', 'pack.w3.ops_on_1k', 'ops_per_s', '{:.1f}', True),
        ('Q1 1 KiB', 'pack', 'pack.w3.peak_on_1k', 'owner_peak_GiB', '{:.2f}', False)):
    wnd = 'W3' if key.startswith('pack.w3.') else 'W1'
    row = pp(cell, arm, wnd)
    w, wi = {}, {}
    spec = {'key': key, 'file': PP, 'where': {'cell': cell, 'arm': arm, 'window': wnd},
            'where_in': {}, 'cols': [col], 'agg': 'first', 'fmt': fmt}
    if grp:
        spec['group'] = True
    SPECS.append(spec)

# ------------------------------------------------------------------ Q2 fair / Q5 / Q6 fair
D('q2.nat_rate_100k', 'q2-read.csv', {'offered': 100000}, None, ['native_ok'], 'min', group=True)
D('q2.dist_rate_100k_min', 'q2-read.csv', {'offered': 100000}, None, ['dist_ok'], 'min', group=True)
D('q2.dist_rate_100k_max', 'q2-read.csv', {'offered': 100000}, None, ['dist_ok'], 'max', group=True)
D('q2.nat_p99_max', 'q2-read.csv', None, None, ['native_api_p99'], 'max')
D('q2.dist_p99_min', 'q2-read.csv', None, None, ['dist_api_p99'], 'min')
D('q2.dist_p99_max', 'q2-read.csv', None, None, ['dist_api_p99'], 'max')
D('q2.dist_rej_min', 'q2-read.csv', {'offered': 100000}, None, ['dist_rej'], 'min', '{:.0f}', group=True)
D('q2.dist_rej_max', 'q2-read.csv', {'offered': 100000}, None, ['dist_rej'], 'max', '{:.0f}', group=True)
D('q2.nat_rej_100k', 'q2-read.csv', {'offered': 100000}, None, ['native_rej'], 'max', '{:.0f}')
D('q2.resp_min_ms', 'q2-read.csv', None, None, ['native_resp_p99', 'dist_resp_p99'], 'min', '{:.2f}', scale=0.001)
D('q2.resp_max_ms', 'q2-read.csv', None, None, ['native_resp_p99', 'dist_resp_p99'], 'max', '{:.2f}', scale=0.001)
D('q2.nat_put_10k', 'q2-put.csv', {'offered': 10000}, None, ['native_ok'], 'first', group=True)
D('q2.w1_put_rej_10k', 'q2-put.csv', {'offered': 10000}, None, ['w1_rej'], 'first', '{:.0f}')
D('q2.nat_put_p99_min', 'q2-put.csv', None, None, ['native_api_p99'], 'min')
D('q2.nat_put_p99_max', 'q2-put.csv', None, None, ['native_api_p99'], 'max')
D('q2.w1_put_p99_min', 'q2-put.csv', None, None, ['w1_api_p99'], 'min')
D('q2.w1_put_p99_max', 'q2-put.csv', None, None, ['w1_api_p99'], 'max')
D('q2.nat_put_rej_100k', 'q2-put.csv', {'offered': 100000}, None, ['native_rej'], 'first', '{:.0f}', group=True)
D('q2.w1_put_rej_100k', 'q2-put.csv', {'offered': 100000}, None, ['w1_rej'], 'first', '{:.0f}', group=True)
D('q2.nat_put_rej_50k', 'q2-put.csv', {'offered': 50000}, None, ['native_rej'], 'first', '{:.0f}', group=True)
D('q2.w1_put_rej_50k', 'q2-put.csv', {'offered': 50000}, None, ['w1_rej'], 'first', '{:.0f}', group=True)
D('q2.nat_put_100k', 'q2-put.csv', {'offered': 100000}, None, ['native_ok'], 'first', group=True)
D('q2.w1_put_100k', 'q2-put.csv', {'offered': 100000}, None, ['w1_ok'], 'first', group=True)

D('q5.ratio_min', 'q5.csv', None, None, ['ratio'], 'min', '{:.2f}')
D('q5.ratio_max', 'q5.csv', None, None, ['ratio'], 'max', '{:.2f}')
D('q5.nat_b32_c16', 'q5.csv', {'batch': 32, 'c': 16}, None, ['native_batches_s'], 'first', group=True)
D('q5.w1_b32_c16', 'q5.csv', {'batch': 32, 'c': 16}, None, ['w1_batches_s'], 'first', group=True)
D('q5.w1_b32_c8', 'q5.csv', {'batch': 32, 'c': 8}, None, ['w1_batches_s'], 'first', group=True)
D('q5.nat_b32_c1_p50', 'q5.csv', {'batch': 32, 'c': 1}, None, ['native_api_p50'], 'first')
D('q5.nat_b32_c16_p50', 'q5.csv', {'batch': 32, 'c': 16}, None, ['native_api_p50'], 'first')
D('q5.w1_b32_c1_p50', 'q5.csv', {'batch': 32, 'c': 1}, None, ['w1_api_p50'], 'first')
D('q5.w1_b32_c16_p50', 'q5.csv', {'batch': 32, 'c': 16}, None, ['w1_api_p50'], 'first')
D('q5.nat_b256_c16', 'q5.csv', {'batch': 256, 'c': 16}, None, ['native_batches_s'], 'first', group=True)
D('q5.w1_b256_c16', 'q5.csv', {'batch': 256, 'c': 16}, None, ['w1_batches_s'], 'first', group=True)
D('q5.ratio_b32_c16', 'q5.csv', {'batch': 32, 'c': 16}, None, ['ratio'], 'first', '{:.2f}')
D('q5.ratio_b256_c16', 'q5.csv', {'batch': 256, 'c': 16}, None, ['ratio'], 'first', '{:.2f}')

Q6 = 'q6.csv'
D('q6.ratio_min', Q6, None, None, ['ratio'], 'min', '{:.2f}')
D('q6.ratio_max', Q6, None, None, ['ratio'], 'max', '{:.2f}')
D('q6.nat_ops_max', Q6, None, None, ['nat_ops'], 'max', group=True)
D('q6.nat_ops_min', Q6, None, None, ['nat_ops'], 'min', group=True)
D('q6.dist_ops_min', Q6, None, None, ['dist_ops'], 'min', group=True)
D('q6.dist_ops_max', Q6, None, None, ['dist_ops'], 'max', group=True)
D('q6.nat_commit_max', Q6, None, None, ['nat_commits'], 'max')
D('q6.nat_commit_min', Q6, None, None, ['nat_commits'], 'min')
D('q6.dist_commit_min', Q6, None, None, ['dist_commits'], 'min')
D('q6.dist_commit_max', Q6, None, None, ['dist_commits'], 'max')
D('q6.nat_commit_p50_min', Q6, None, None, ['nat_commit_p50'], 'min')
D('q6.nat_commit_p50_max', Q6, None, None, ['nat_commit_p50'], 'max')
D('q6.dist_commit_p50_min', Q6, None, None, ['dist_commit_p50'], 'min')
D('q6.dist_commit_p50_max', Q6, None, None, ['dist_commit_p50'], 'max')
D('q6.nat_commit_p99_max', Q6, None, None, ['nat_commit_p99'], 'max')
D('q6.dist_commit_p99_min', Q6, None, None, ['dist_commit_p99'], 'min')
D('q6.dist_commit_p99_max', Q6, None, None, ['dist_commit_p99'], 'max')
D('q6.nat_get_p50_min', Q6, None, None, ['nat_get_p50'], 'min')
D('q6.nat_get_p50_max', Q6, None, None, ['nat_get_p50'], 'max')
D('q6.dist_get_p50_min', Q6, None, None, ['dist_get_p50'], 'min')
D('q6.dist_get_p50_max', Q6, None, None, ['dist_get_p50'], 'max')
D('q6.nat_get_p99_min', Q6, None, None, ['nat_get_p99'], 'min')
D('q6.nat_get_p99_max', Q6, None, None, ['nat_get_p99'], 'max')
D('q6.dist_get_p99_min', Q6, None, None, ['dist_get_p99'], 'min')
D('q6.dist_get_p99_max', Q6, None, None, ['dist_get_p99'], 'max')
D('q6.nat_resp_p99_min_ms', Q6, None, None, ['nat_get_resp_p99'], 'min', '{:.2f}', scale=0.001)
D('q6.nat_resp_p99_max_ms', Q6, None, None, ['nat_get_resp_p99'], 'max', '{:.2f}', scale=0.001)
D('q6.dist_resp_p99_min_ms', Q6, None, None, ['dist_get_resp_p99'], 'min', '{:.2f}', scale=0.001)
D('q6.dist_resp_p99_max_ms', Q6, None, None, ['dist_get_resp_p99'], 'max', '{:.2f}', scale=0.001)

# ------------------------------------------------------------------ mechanism study: Q2 16-in-flight, Q5, Q6
Q2R = 'gcp-q2-3r.csv'
D('fix.q2_1o_400', Q2R, {'cell': 'read 1 KiB, 1 owner', 'offered': 400000}, None, ['realized_mean'], 'first', group=True)
D('fix.q2_1o_400_min', Q2R, {'cell': 'read 1 KiB, 1 owner', 'offered': 400000}, None, ['realized_min'], 'first', group=True)
D('fix.q2_1o_400_max', Q2R, {'cell': 'read 1 KiB, 1 owner', 'offered': 400000}, None, ['realized_max'], 'first', group=True)
D('fix.q2_1o_800', Q2R, {'cell': 'read 1 KiB, 1 owner', 'offered': 800000}, None, ['realized_mean'], 'first', group=True)
D('fix.q2_1o_800_min', Q2R, {'cell': 'read 1 KiB, 1 owner', 'offered': 800000}, None, ['realized_min'], 'first', group=True)
D('fix.q2_1o_800_max', Q2R, {'cell': 'read 1 KiB, 1 owner', 'offered': 800000}, None, ['realized_max'], 'first', group=True)
D('fix.q2_5o_400', Q2R, {'cell': 'read 1 KiB, 5 owners', 'offered': 400000}, None, ['realized_mean'], 'first', group=True)
D('fix.q2_5o_400_min', Q2R, {'cell': 'read 1 KiB, 5 owners', 'offered': 400000}, None, ['realized_min'], 'first', group=True)
D('fix.q2_5o_400_max', Q2R, {'cell': 'read 1 KiB, 5 owners', 'offered': 400000}, None, ['realized_max'], 'first', group=True)
D('fix.q2_5o_800', Q2R, {'cell': 'read 1 KiB, 5 owners', 'offered': 800000}, None, ['realized_mean'], 'first', group=True)
D('fix.q2_5o_800_min', Q2R, {'cell': 'read 1 KiB, 5 owners', 'offered': 800000}, None, ['realized_min'], 'first', group=True)
D('fix.q2_5o_800_max', Q2R, {'cell': 'read 1 KiB, 5 owners', 'offered': 800000}, None, ['realized_max'], 'first', group=True)
D('fix.q2_put5_400', Q2R, {'cell': 'put-new 64 B, 5 owners', 'offered': 400000}, None, ['realized_mean'], 'first', group=True)
D('fix.q2_put5_400_min', Q2R, {'cell': 'put-new 64 B, 5 owners', 'offered': 400000}, None, ['realized_min'], 'first', group=True)
D('fix.q2_put5_400_max', Q2R, {'cell': 'put-new 64 B, 5 owners', 'offered': 400000}, None, ['realized_max'], 'first', group=True)
D('fix.q2_put5_800', Q2R, {'cell': 'put-new 64 B, 5 owners', 'offered': 800000}, None, ['realized_mean'], 'first', group=True)
D('fix.q2_put5_800_min', Q2R, {'cell': 'put-new 64 B, 5 owners', 'offered': 800000}, None, ['realized_min'], 'first', group=True)
D('fix.q2_put5_800_max', Q2R, {'cell': 'put-new 64 B, 5 owners', 'offered': 800000}, None, ['realized_max'], 'first', group=True)
D('fix.q2_nat_read_400', Q2R, {'cell': 'read 1 KiB, native', 'offered': 400000}, None, ['realized_mean'], 'first', group=True)
D('fix.q2_nat_read_800', Q2R, {'cell': 'read 1 KiB, native', 'offered': 800000}, None, ['realized_mean'], 'first', group=True)
D('fix.q2_nat_put_400', Q2R, {'cell': 'put-new 64 B, native', 'offered': 400000}, None, ['realized_mean'], 'first', group=True)
D('fix.q2_nat_put_800', Q2R, {'cell': 'put-new 64 B, native', 'offered': 800000}, None, ['realized_mean'], 'first', group=True)
D('fix.q2_nat_put_800_min', Q2R, {'cell': 'put-new 64 B, native', 'offered': 800000}, None, ['realized_min'], 'first', group=True)
D('fix.q2_nat_put_800_max', Q2R, {'cell': 'put-new 64 B, native', 'offered': 800000}, None, ['realized_max'], 'first', group=True)
D('fix.q2_inflight_min', Q2R, None,
  {'cell': ['read 1 KiB, 1 owner', 'read 1 KiB, 5 owners', 'put-new 64 B, 5 owners']},
  ['inflight'], 'min', '{:.2f}')
D('fix.q2_inflight_max', Q2R, None,
  {'cell': ['read 1 KiB, 1 owner', 'read 1 KiB, 5 owners', 'put-new 64 B, 5 owners']},
  ['inflight'], 'max', '{:.2f}')
PCT('fix.q2_5o_gain_400', Q2R,
    SEL({'cell': 'read 1 KiB, 1 owner', 'offered': 400000}, cols=['realized_mean']),
    SEL({'cell': 'read 1 KiB, 5 owners', 'offered': 400000}, cols=['realized_mean']),
    '{:+.1f}')
PCT('fix.q2_5o_gain_800', Q2R,
    SEL({'cell': 'read 1 KiB, 1 owner', 'offered': 800000}, cols=['realized_mean']),
    SEL({'cell': 'read 1 KiB, 5 owners', 'offered': 800000}, cols=['realized_mean']),
    '{:+.1f}')
RATIO_OF('fix.q2_ratio_nat_1o_800', Q2R,
         SEL({'cell': 'read 1 KiB, native', 'offered': 800000}, cols=['realized_mean']),
         SEL({'cell': 'read 1 KiB, 1 owner', 'offered': 800000}, cols=['realized_mean']),
         '{:.2f}')
RATIO_OF('fix.q2_ratio_nat_5o_800', Q2R,
         SEL({'cell': 'read 1 KiB, native', 'offered': 800000}, cols=['realized_mean']),
         SEL({'cell': 'read 1 KiB, 5 owners', 'offered': 800000}, cols=['realized_mean']),
         '{:.2f}')
RATIO_OF('fix.q2_ratio_nat_put_800', Q2R,
         SEL({'cell': 'put-new 64 B, native', 'offered': 800000}, cols=['realized_mean']),
         SEL({'cell': 'put-new 64 B, 5 owners', 'offered': 800000}, cols=['realized_mean']),
         '{:.2f}')
# diag1 8-shard cells
QS = 'gcp-q2-8shard.csv'
D('fix.q2s_dist_read', QS, {'arm': 'dist read 1 KiB'}, None, ['realized'], 'first', group=True)
D('fix.q2s_dist_read_rej', QS, {'arm': 'dist read 1 KiB'}, None, ['rejects'], 'first', '{:.0f}', group=True)
D('fix.q2s_dist_read_p50', QS, {'arm': 'dist read 1 KiB'}, None, ['p50'], 'first')
D('fix.q2s_dist_read_p99', QS, {'arm': 'dist read 1 KiB'}, None, ['p99'], 'first')
D('fix.q2s_dist_read_infl', QS, {'arm': 'dist read 1 KiB'}, None, ['inflight'], 'first', '{:.2f}')
D('fix.q2s_dist_put', QS, {'arm': 'dist put 64 B'}, None, ['realized'], 'first', group=True)
D('fix.q2s_dist_put_rej', QS, {'arm': 'dist put 64 B'}, None, ['rejects'], 'first', '{:.0f}', group=True)
D('fix.q2s_dist_put_p50', QS, {'arm': 'dist put 64 B'}, None, ['p50'], 'first')
D('fix.q2s_dist_put_p99', QS, {'arm': 'dist put 64 B'}, None, ['p99'], 'first')
D('fix.q2s_dist_put_infl', QS, {'arm': 'dist put 64 B'}, None, ['inflight'], 'first', '{:.2f}')
D('fix.q2s_nat_read', QS, {'arm': 'native read 1 KiB'}, None, ['realized'], 'first', group=True)
D('fix.q2s_nat_read_p50', QS, {'arm': 'native read 1 KiB'}, None, ['p50'], 'first')
D('fix.q2s_nat_read_p99', QS, {'arm': 'native read 1 KiB'}, None, ['p99'], 'first')
D('fix.q2s_nat_put', QS, {'arm': 'native put 64 B'}, None, ['realized'], 'first', group=True)
D('fix.q2s_nat_put_p50', QS, {'arm': 'native put 64 B'}, None, ['p50'], 'first')
D('fix.q2s_nat_put_p99', QS, {'arm': 'native put 64 B'}, None, ['p99'], 'first')
# R1b Q5
Q5R = 'gcp-q5-3r.csv'
D('fix.q5_c1_dist', Q5R, {'cell': 'distributed c1'}, None, ['batches_mean'], 'first', group=True)
D('fix.q5_c1_dist_min', Q5R, {'cell': 'distributed c1'}, None, ['batches_min'], 'first', group=True)
D('fix.q5_c1_dist_max', Q5R, {'cell': 'distributed c1'}, None, ['batches_max'], 'first', group=True)
D('fix.q5_c1_nat', Q5R, {'cell': 'native c1'}, None, ['batches_mean'], 'first', group=True)
D('fix.q5_c1_nat_min', Q5R, {'cell': 'native c1'}, None, ['batches_min'], 'first', group=True)
D('fix.q5_c1_nat_max', Q5R, {'cell': 'native c1'}, None, ['batches_max'], 'first', group=True)
D('fix.q5_c16_dist', Q5R, {'cell': 'distributed c16'}, None, ['batches_mean'], 'first', group=True)
D('fix.q5_c16_dist_min', Q5R, {'cell': 'distributed c16'}, None, ['batches_min'], 'first', group=True)
D('fix.q5_c16_dist_max', Q5R, {'cell': 'distributed c16'}, None, ['batches_max'], 'first', group=True)
D('fix.q5_c16_nat', Q5R, {'cell': 'native c16'}, None, ['batches_mean'], 'first', group=True)
D('fix.q5_c16_nat_min', Q5R, {'cell': 'native c16'}, None, ['batches_min'], 'first', group=True)
D('fix.q5_c16_nat_max', Q5R, {'cell': 'native c16'}, None, ['batches_max'], 'first', group=True)
D('fix.q5_c16_inflight', Q5R, {'cell': 'distributed c16'}, None, ['inflight'], 'first', '{:.2f}')
RATIO_OF('fix.q5_c16_nat_ratio', Q5R,
         SEL({'cell': 'native c16'}, cols=['batches_mean']),
         SEL({'cell': 'distributed c16'}, cols=['batches_mean']), '{:.2f}')
# R1b Q6
Q6R = 'gcp-q6-3r.csv'
D('fix.q6r_c1_dist', Q6R, {'cell': 'c1 distributed'}, None, ['calls_mean'], 'first', group=True)
D('fix.q6r_c1_dist_min', Q6R, {'cell': 'c1 distributed'}, None, ['calls_min'], 'first', group=True)
D('fix.q6r_c1_dist_max', Q6R, {'cell': 'c1 distributed'}, None, ['calls_max'], 'first', group=True)
D('fix.q6r_c1_nat', Q6R, {'cell': 'c1 native'}, None, ['calls_mean'], 'first', group=True)
D('fix.q6r_c8_dist', Q6R, {'cell': 'c8 distributed'}, None, ['calls_mean'], 'first', group=True)
D('fix.q6r_c8_dist_min', Q6R, {'cell': 'c8 distributed'}, None, ['calls_min'], 'first', group=True)
D('fix.q6r_c8_dist_max', Q6R, {'cell': 'c8 distributed'}, None, ['calls_max'], 'first', group=True)
D('fix.q6r_c8_nat', Q6R, {'cell': 'c8 native'}, None, ['calls_mean'], 'first', group=True)
D('fix.q6r_c1_get_p50_dist', Q6R, {'cell': 'c1 distributed'}, None, ['get_p50'], 'first')
D('fix.q6r_c1_get_p50_nat', Q6R, {'cell': 'c1 native'}, None, ['get_p50'], 'first')
D('fix.q6r_c1_get_p99_dist', Q6R, {'cell': 'c1 distributed'}, None, ['get_p99'], 'first')
D('fix.q6r_c1_get_p99_nat', Q6R, {'cell': 'c1 native'}, None, ['get_p99'], 'first')
D('fix.q6r_c1_commit_p50_dist', Q6R, {'cell': 'c1 distributed'}, None, ['commit_p50'], 'first')
D('fix.q6r_c1_commit_p50_nat', Q6R, {'cell': 'c1 native'}, None, ['commit_p50'], 'first')
D('fix.q6r_c8_get_p50_dist', Q6R, {'cell': 'c8 distributed'}, None, ['get_p50'], 'first')
D('fix.q6r_c8_get_p50_nat', Q6R, {'cell': 'c8 native'}, None, ['get_p50'], 'first')
D('fix.q6r_c8_get_p99_dist', Q6R, {'cell': 'c8 distributed'}, None, ['get_p99'], 'first')
D('fix.q6r_c8_get_p99_nat', Q6R, {'cell': 'c8 native'}, None, ['get_p99'], 'first')
D('fix.q6r_c8_commit_p50_dist', Q6R, {'cell': 'c8 distributed'}, None, ['commit_p50'], 'first')
D('fix.q6r_c8_commit_p50_nat', Q6R, {'cell': 'c8 native'}, None, ['commit_p50'], 'first')
D('fix.q6r_c8_inflight_dist', Q6R, {'cell': 'c8 distributed'}, None, ['inflight'], 'first', '{:.2f}')
D('fix.q6r_c8_inflight_nat', Q6R, {'cell': 'c8 native'}, None, ['inflight'], 'first', '{:.2f}')
RATIO_OF('fix.q6r_c1_ratio', Q6R,
         SEL({'cell': 'c1 native'}, cols=['calls_mean']),
         SEL({'cell': 'c1 distributed'}, cols=['calls_mean']), '{:.2f}')
RATIO_OF('fix.q6r_c8_ratio', Q6R,
         SEL({'cell': 'c8 native'}, cols=['calls_mean']),
         SEL({'cell': 'c8 distributed'}, cols=['calls_mean']), '{:.2f}')
RATIO_OF('fix.q6r_scale_dist', Q6R,
         SEL({'cell': 'c8 distributed'}, cols=['calls_mean']),
         SEL({'cell': 'c1 distributed'}, cols=['calls_mean']), '{:.2f}')
# diag1 concurrent-get replay
D('fix.q6_dist', 'gcp-q6-concurrent.csv', {'backend': 'distributed'}, None, ['total_calls_s'], 'first', group=True)
D('fix.q6_nat', 'gcp-q6-concurrent.csv', {'backend': 'native'}, None, ['total_calls_s'], 'first', group=True)
D('fix.q6_get_dist', 'gcp-q6-concurrent.csv', {'backend': 'distributed'}, None, ['get_p50'], 'first')
D('fix.q6_get_nat', 'gcp-q6-concurrent.csv', {'backend': 'native'}, None, ['get_p50'], 'first')
D('fix.q6_get_p99_dist', 'gcp-q6-concurrent.csv', {'backend': 'distributed'}, None, ['get_p99'], 'first')
D('fix.q6_get_p99_nat', 'gcp-q6-concurrent.csv', {'backend': 'native'}, None, ['get_p99'], 'first')
D('fix.q6_commit_dist', 'gcp-q6-concurrent.csv', {'backend': 'distributed'}, None, ['commit_p50'], 'first')
D('fix.q6_commit_nat', 'gcp-q6-concurrent.csv', {'backend': 'native'}, None, ['commit_p50'], 'first')
D('fix.q6_inflight_dist', 'gcp-q6-concurrent.csv', {'backend': 'distributed'}, None, ['inflight'], 'first', '{:.2f}')
RATIO_OF('fix.q6_ratio', 'gcp-q6-concurrent.csv',
         SEL({'backend': 'native'}, cols=['total_calls_s']),
         SEL({'backend': 'distributed'}, cols=['total_calls_s']), '{:.2f}')

# ------------------------------------------------------------------ parallel regime
PC = 'par-cross.csv'


def pc(work, col, key, fmt='{:.1f}', group=True):
    D(key, PC, {'workload': work}, None, [col], 'first', fmt, group=group)


pc('1 KiB read c1', 'dist', 'par.dist_read1k_c1', '{:.0f}')
pc('1 KiB read c1', 'nat16', 'par.nat16_read1k_c1', '{:.0f}')
pc('1 KiB read c1', 'nat48', 'par.nat48_read1k_c1', '{:.0f}')
pc('1 KiB read c1', 'dist_16', 'par.r_read1k_c1', '{:.3f}')
pc('1 KiB read c1', 'dist_48', 'par.r48_read1k_c1', '{:.3f}')
pc('1 KiB read c4', 'dist', 'par.dist_read1k_c4', '{:.0f}')
pc('1 KiB read c4', 'dist_16', 'par.r_read1k_c4', '{:.3f}')
pc('1 KiB read c16', 'dist', 'par.dist_read1k_c16', '{:.0f}')
pc('1 KiB read c16', 'nat16', 'par.nat16_read1k_c16', '{:.0f}')
pc('1 KiB read c16', 'nat48', 'par.nat48_read1k_c16', '{:.0f}')
pc('1 KiB read c16', 'dist_16', 'par.r_read1k_c16', '{:.3f}')
pc('1 KiB read c64', 'dist', 'par.dist_read1k_c64')
pc('1 KiB read c64', 'nat16', 'par.nat16_read1k_c64')
pc('1 KiB read c64', 'nat48', 'par.nat48_read1k_c64')
pc('1 KiB read c64', 'dist_16', 'par.ratio_read1k_c64', '{:.3f}', False)
pc('1 KiB read c64', 'dist_48', 'par.ratio48_read1k_c64', '{:.3f}', False)
pc('1 KiB read c256', 'dist', 'par.dist_read1k_c256', '{:.0f}')
pc('1 KiB read c256', 'nat16', 'par.nat16_read1k_c256', '{:.0f}')
pc('1 KiB read c256', 'nat48', 'par.nat48_read1k_c256', '{:.0f}')
pc('1 KiB read c256', 'dist_16', 'par.ratio_read1k_c256', '{:.3f}', False)
pc('1 KiB read c256', 'dist_48', 'par.ratio48_read1k_c256', '{:.3f}', False)
pc('1 KiB write c64', 'dist', 'par.dist_write1k_c64', '{:.0f}')
pc('1 KiB write c64', 'nat16', 'par.nat16_write1k_c64', '{:.0f}')
pc('1 KiB write c64', 'nat48', 'par.nat48_write1k_c64', '{:.0f}')
pc('1 KiB write c64', 'dist_16', 'par.ratio_write1k_c64', '{:.3f}', False)
pc('1 KiB write c64', 'dist_48', 'par.ratio48_write1k_c64', '{:.3f}', False)
pc('1 KiB mix50 c64', 'dist', 'par.dist_mix1k_c64', '{:.0f}')
pc('1 KiB mix50 c64', 'nat16', 'par.nat16_mix1k_c64', '{:.0f}')
pc('1 KiB mix50 c64', 'dist_16', 'par.ratio_mix1k_c64', '{:.3f}', False)
pc('64 KiB read c1', 'dist', 'par.dist_read64k_c1', '{:.0f}')
pc('64 KiB read c1', 'nat16', 'par.nat16_read64k_c1', '{:.0f}')
pc('64 KiB read c1', 'nat48', 'par.nat48_read64k_c1', '{:.0f}')
pc('64 KiB read c1', 'dist_16', 'par.ratio_read64k_c1', '{:.3f}', False)
pc('64 KiB read c16', 'dist', 'par.dist_read64k_c16', '{:.0f}')
pc('64 KiB read c16', 'nat16', 'par.nat16_read64k_c16', '{:.0f}')
pc('64 KiB read c16', 'nat48', 'par.nat48_read64k_c16', '{:.0f}')
pc('64 KiB read c16', 'dist_16', 'par.ratio_read64k_c16', '{:.3f}', False)
pc('64 KiB read c64', 'dist', 'par.dist_read64k_c64', '{:.0f}')
pc('64 KiB read c64', 'nat16', 'par.nat16_read64k_c64', '{:.0f}')
pc('64 KiB read c64', 'nat48', 'par.nat48_read64k_c64', '{:.0f}')
pc('64 KiB read c64', 'dist_16', 'par.ratio_read64k_c64', '{:.3f}', False)
pc('64 KiB read c64', 'dist_48', 'par.ratio48_read64k_c64', '{:.3f}', False)
pc('64 KiB read c256', 'dist', 'par.dist_read64k_c256', '{:.0f}')
pc('64 KiB read c256', 'dist_16', 'par.ratio_read64k_c256', '{:.3f}', False)
pc('64 KiB read c256', 'nat16', 'par.nat16_read64k_c256', '{:.0f}')
pc('64 KiB write c64', 'dist', 'par.dist_over64k_c64', '{:.0f}')
pc('64 KiB write c64', 'nat16', 'par.nat16_over64k_c64', '{:.0f}')
pc('64 KiB write c64', 'nat48', 'par.nat48_over64k_c64', '{:.0f}')
pc('64 KiB write c64', 'dist_16', 'par.ratio_over64k_c64', '{:.3f}', False)
pc('64 KiB write c64', 'dist_48', 'par.ratio48_over64k_c64', '{:.3f}', False)
pc('64 KiB mix50 c16', 'dist', 'par.dist_mix64k_c16', '{:.0f}')
pc('64 KiB mix50 c16', 'nat16', 'par.nat16_mix64k_c16', '{:.0f}')
pc('64 KiB mix50 c16', 'nat48', 'par.nat48_mix64k_c16', '{:.0f}')
pc('64 KiB mix50 c16', 'dist_16', 'par.ratio_mix64k_c16', '{:.3f}', False)
pc('64 KiB mix50 c16', 'dist_48', 'par.ratio48_mix64k_c16', '{:.3f}', False)
D('par.perhost_best', PC, {'workload': '64 KiB write c64'}, None, ['dist_host_16'], 'first', '{:.3f}')
D('par.perhost_worst', PC, None, None, ['dist_host_16'], 'min', '{:.3f}')
D('par.perhost_best_all', PC, None, None, ['dist_host_16'], 'max', '{:.3f}')

# latencies in the parallel regime
PL1 = 'par-lat-1k.csv'
PL64 = 'par-lat-64k.csv'
PCT('par.read1k_gain_c16_c64', PC,
    SEL({'workload': '1 KiB read c16'}, cols=['dist']),
    SEL({'workload': '1 KiB read c64'}, cols=['dist']), '{:+.1f}')
PCT('par.read1k_drop_c64_c256', PC,
    SEL({'workload': '1 KiB read c64'}, cols=['dist']),
    SEL({'workload': '1 KiB read c256'}, cols=['dist']), '{:+.1f}')
D('par.p50_read1k_c16', PL1, {'workload': 'read-c16'}, None, ['dist_p50'], 'first', '{:.0f}', group=True)
D('par.p50_read1k_c64', PL1, {'workload': 'read-c64'}, None, ['dist_p50'], 'first', '{:.0f}', group=True)
D('par.p50_read1k_c256', PL1, {'workload': 'read-c256'}, None, ['dist_p50'], 'first', '{:.0f}', group=True)
D('par.p50_read64k_c16', PL64, {'workload': 'read-c16'}, None, ['dist_p50'], 'first', '{:.0f}', group=True)
D('par.p50_read64k_c64', PL64, {'workload': 'read-c64'}, None, ['dist_p50'], 'first', '{:.0f}', group=True)
D('par.p50_read64k_c256', PL64, {'workload': 'read-c256'}, None, ['dist_p50'], 'first', '{:.0f}', group=True)
D('par.p99_mix64k_dist', PL64, {'workload': 'mix50-c16'}, None, ['dist_p99'], 'first', '{:.0f}')
D('par.p99_mix64k_48', PL64, {'workload': 'mix50-c16'}, None, ['n48_p99'], 'first', '{:.0f}')
D('par.p99_over64k_dist', PL64, {'workload': 'write-c64'}, None, ['dist_p99'], 'first', '{:.0f}')
D('par.p99_over64k_48', PL64, {'workload': 'write-c64'}, None, ['n48_p99'], 'first', '{:.0f}')

# footprint and residency
PF = 'par-footprint.csv'


def pf(col, key, fmt='{:.2f}', group=False):
    D(key, PF, None, None, [col], 'first', fmt, group=group)


pf('block_b', 'par.block_b', '{:.0f}', True)
pf('devwrite_lo', 'par.devwrite_lo')
pf('devwrite_hi', 'par.devwrite_hi')
pf('values_gb', 'par.values_gb')
pf('write_ratio_lo', 'par.write_ratio_lo')
pf('write_ratio_hi', 'par.write_ratio_hi')
pf('kib_per_value', 'par.kib_per_value')
pf('ctrl_dev_gb', 'par.ctrl_dev_gb')
pf('ctrl_values_gb', 'par.ctrl_values_gb')
pf('ctrl_ratio', 'par.ctrl_ratio')
pf('owner_cap_gb', 'par.owner_cap_gb')
pf('fits_pct', 'par.fits_pct', '{:.0f}')
pf('owner_total_gb', 'par.owner_total_gb')
pf('cap_miss', 'par.cap_miss')
pf('device_miss', 'par.device_miss')
pf('values64_per_owner_gb', 'par.values64_per_owner_gb')
pf('data64_gb', 'par.data64_gb')
pf('nat16_ratio', 'par.nat16_ratio')
pf('nat16_gb', 'par.nat16_gb')
pf('nat48_ratio', 'par.nat48_ratio')
pf('nat48_gb', 'par.nat48_gb')
D('par.hit_1k', 'par-hit.csv', {'case': 'dist 1+5, 1 KiB: field'}, None, ['read_c64'], 'first', '{:.2f}')
D('par.hit_64k', 'par-hit.csv', {'case': 'dist 1+5, 64 KiB: field'}, None, ['read_c64'], 'first', '{:.2f}')
D('par.hit_64k_mix', 'par-hit.csv', {'case': 'dist 1+5, 64 KiB: field'}, None, ['mix_c16'], 'first', '{:.2f}')
D('par.hit_nat16_64k_lo', 'par-hit.csv', {'case': 'native -16, 64 KiB: field'}, None, ['read_c16', 'read_c64', 'read_c256'], 'min', '{:.3f}')
D('par.hit_nat16_64k_hi', 'par-hit.csv', {'case': 'native -16, 64 KiB: field'}, None, ['read_c16', 'read_c64', 'read_c256'], 'max', '{:.3f}')
D('par.hit_nat48_1k_lo', 'par-hit.csv', {'case': 'native -48, 1 KiB: field'}, None, ['read_c1', 'read_c16', 'read_c64', 'read_c256'], 'min', '{:.3f}')
D('par.hit_nat48_1k_hi', 'par-hit.csv', {'case': 'native -48, 1 KiB: field'}, None, ['read_c1', 'read_c16', 'read_c64', 'read_c256'], 'max', '{:.3f}')
D('par.hit_nat48_64k', 'par-hit.csv', {'case': 'native -48, 64 KiB: field'}, None, ['read_c64'], 'first', '{:.3f}')
D('par.miss_1k_c64', 'par-hit.csv', {'case': 'dist 1+5, 1 KiB: estimated miss'}, None, ['read_c64'], 'first', '{:.2f}')
D('par.dev_1k_c1', 'par-hit-device.csv', {'case': 'dist 1+5, 1 KiB: device/requested'}, None, ['read_c1'], 'first', '{:.3f}')
D('par.dev_1k_c64', 'par-hit-device.csv', {'case': 'dist 1+5, 1 KiB: device/requested'}, None, ['read_c64'], 'first', '{:.3f}')
D('par.dev_64k_c64', 'par-hit-device.csv', {'case': 'dist 1+5, 64 KiB: device'}, None, ['read_c64'], 'first', '{:.3f}')

# spread, fill, reopen, replay
PS = 'par-spread.csv'
for row in TABLES[PS]:
    key = 'par.spread_{}_{}'.format(
        row['backend'].replace(' ', '_').replace('+', 'p').replace('-', 'm'),
        row['point'])
    D(key, PS, {'backend': row['backend'], 'point': row['point']}, None,
      ['spread_pct'], 'first', '{:.2f}')
D('par.spread_dist_1k_c16', PS, {'backend': 'dist 1+5', 'point': 'c16'}, None, ['spread_pct'], 'first', '{:.1f}')
D('par.spread_dist_1k_c64', PS, {'backend': 'dist 1+5', 'point': 'c64'}, None, ['spread_pct'], 'first', '{:.1f}')
D('par.spread_nat16_1k_c16', PS, {'backend': 'native -16', 'point': 'c16'}, None, ['spread_pct'], 'first', '{:.1f}')
D('par.spread_nat16_1k_c64', PS, {'backend': 'native -16', 'point': 'c64'}, None, ['spread_pct'], 'first', '{:.1f}')
D('par.spread_nat48_1k_c16', PS, {'backend': 'native -48', 'point': 'c16'}, None, ['spread_pct'], 'first', '{:.1f}')
D('par.spread_nat48_1k_c64', PS, {'backend': 'native -48', 'point': 'c64'}, None, ['spread_pct'], 'first', '{:.1f}')

FILL = 'par-fill.csv'
for backend, size, tag in (('dist 1+5', '1 KiB', 'dist1k'), ('native -16', '1 KiB', 'nat16_1k'),
                           ('native -48', '1 KiB', 'nat48_1k'), ('dist 1+5', '64 KiB', 'dist64k'),
                           ('native -16', '64 KiB', 'nat16_64k'), ('native -48', '64 KiB', 'nat48_64k')):
    D('par.fill_entries_' + tag, FILL, {'backend': backend, 'size': size}, None, ['fill_entries_s'], 'first', '{:.0f}', group=True)
    D('par.fill_seconds_' + tag, FILL, {'backend': backend, 'size': size}, None, ['fill_seconds'], 'first', '{:.0f}', group=True)
    D('par.fill_gb_' + tag, FILL, {'backend': backend, 'size': size}, None, ['value_gb'], 'first', '{:.1f}')
    D('par.fill_entries_n_' + tag, FILL, {'backend': backend, 'size': size}, None, ['entries'], 'first', '{:.0f}', group=True)
PCT('par.fill_ratio_1k', FILL,
    SEL({'backend': 'native -16', 'size': '1 KiB'}, cols=['fill_entries_s']),
    SEL({'backend': 'dist 1+5', 'size': '1 KiB'}, cols=['fill_entries_s']), '{:.2f}')
# fill ratio as x slower: native/dist
RATIO_OF('par.fill_slow_1k', FILL,
         SEL({'backend': 'native -16', 'size': '1 KiB'}, cols=['fill_entries_s']),
         SEL({'backend': 'dist 1+5', 'size': '1 KiB'}, cols=['fill_entries_s']), '{:.2f}')
RATIO_OF('par.fill_speed_64k', FILL,
         SEL({'backend': 'dist 1+5', 'size': '64 KiB'}, cols=['fill_entries_s']),
         SEL({'backend': 'native -16', 'size': '64 KiB'}, cols=['fill_entries_s']), '{:.2f}')
REO = 'par-reopen.csv'
D('par.reopen_dist_1k', REO, {'backend': 'dist 1+5', 'size': '1 KiB'}, None, ['case_mean'], 'first', '{:.2f}')
D('par.reopen_nat16_1k', REO, {'backend': 'native -16', 'size': '1 KiB'}, None, ['case_mean'], 'first', '{:.1f}')
D('par.reopen_dist_64k', REO, {'backend': 'dist 1+5', 'size': '64 KiB'}, None, ['case_mean'], 'first', '{:.2f}')
D('par.reopen_nat16_64k', REO, {'backend': 'native -16', 'size': '64 KiB'}, None, ['case_mean'], 'first', '{:.1f}')
D('par.reopen_max', REO, None, None, ['case_max'], 'max', '{:.1f}')
RATIO_OF('par.reopen_ratio_1k', REO,
         SEL({'backend': 'native -16', 'size': '1 KiB'}, cols=['case_mean']),
         SEL({'backend': 'dist 1+5', 'size': '1 KiB'}, cols=['case_mean']), '{:.1f}')
RATIO_OF('par.reopen_ratio_64k', REO,
         SEL({'backend': 'native -16', 'size': '64 KiB'}, cols=['case_mean']),
         SEL({'backend': 'dist 1+5', 'size': '64 KiB'}, cols=['case_mean']), '{:.1f}')
REP = 'par-replay.csv'
for be, tag in (('dist 1+5', 'dist'), ('native -16', 'nat')):
    for depth in (4, 16):
        for c in (8, 64):
            w = {'backend': be, 'depth': depth, 'callers': c}
            D('par.rep_{}_k{}_c{}'.format(tag, depth, c), REP, w, None, ['calls_s'], 'first', group=True)
            D('par.rep_{}_get_p50_k{}_c{}'.format(tag, depth, c), REP, w, None, ['get_p50'], 'first')
            D('par.rep_{}_get_p99_k{}_c{}'.format(tag, depth, c), REP, w, None, ['get_p99'], 'first')
            D('par.rep_{}_commit_p50_k{}_c{}'.format(tag, depth, c), REP, w, None, ['commit_p50'], 'first')
            D('par.rep_{}_inflight_k{}_c{}'.format(tag, depth, c), REP, w, None, ['inflight'], 'first', '{:.2f}')
D('par.rep_get_p50_dist', REP, {'backend': 'dist 1+5', 'depth': 4, 'callers': 8}, None, ['get_p50'], 'first')
D('par.rep_get_p50_nat', REP, {'backend': 'native -16', 'depth': 4, 'callers': 8}, None, ['get_p50'], 'first')
D('par.rep_get_p99_dist_c8', REP, {'backend': 'dist 1+5', 'depth': 4, 'callers': 8}, None, ['get_p99'], 'first')
D('par.rep_get_p99_nat_c8', REP, {'backend': 'native -16', 'depth': 4, 'callers': 8}, None, ['get_p99'], 'first')
RATIO_OF('par.rep_nat_over_dist_k4_c8', REP,
         SEL({'backend': 'native -16', 'depth': 4, 'callers': 8}, cols=['calls_s']),
         SEL({'backend': 'dist 1+5', 'depth': 4, 'callers': 8}, cols=['calls_s']), '{:.2f}')
RATIO_OF('par.rep_nat_over_dist_k4_c64', REP,
         SEL({'backend': 'native -16', 'depth': 4, 'callers': 64}, cols=['calls_s']),
         SEL({'backend': 'dist 1+5', 'depth': 4, 'callers': 64}, cols=['calls_s']), '{:.2f}')
RATIO_OF('par.rep_nat_over_dist_k16_c8', REP,
         SEL({'backend': 'native -16', 'depth': 16, 'callers': 8}, cols=['calls_s']),
         SEL({'backend': 'dist 1+5', 'depth': 16, 'callers': 8}, cols=['calls_s']), '{:.2f}')
RATIO_OF('par.rep_nat_over_dist_k16_c64', REP,
         SEL({'backend': 'native -16', 'depth': 16, 'callers': 64}, cols=['calls_s']),
         SEL({'backend': 'dist 1+5', 'depth': 16, 'callers': 64}, cols=['calls_s']), '{:.2f}')
RATIO_OF('par.rep_get_gap', REP,
         SEL({'backend': 'dist 1+5', 'depth': 4, 'callers': 8}, cols=['get_p50']),
         SEL({'backend': 'native -16', 'depth': 4, 'callers': 8}, cols=['get_p50']), '{:.1f}')

# ------------------------------------------------------------------ cross-store macros
for row in TABLES['cross-1kib.csv']:
    st = row['store']
    prof = row['profile']
    D('x.1k.{}.{}_p50'.format(st, prof), 'cross-1kib.csv',
      {'store': st, 'profile': prof}, None, ['p50_us'], 'first', '{:.1f}')
    D('x.1k.{}.{}_p99'.format(st, prof), 'cross-1kib.csv',
      {'store': st, 'profile': prof}, None, ['p99_us'], 'first', '{:.1f}')
for row in TABLES['cross-c1.csv']:
    st = row['store']
    op = row['operation']
    D('x.c1.{}.{}_p50'.format(st, op), 'cross-c1.csv',
      {'store': st, 'operation': op}, None, ['p50_us'], 'first', '{:.1f}')
    D('x.c1.{}.{}_p99'.format(st, op), 'cross-c1.csv',
      {'store': st, 'operation': op}, None, ['p99_us'], 'first', '{:.1f}')
for row in TABLES['cross-64k.csv']:
    D('x.k64.{}.p50'.format(row['store']), 'cross-64k.csv',
      {'store': row['store']}, None, ['p50_us'], 'first', '{:.1f}')
for row in TABLES['cross-diag1.csv']:
    D('x.diag.{}.{}_{}_p50'.format(row['cell'], row['mode'], row['operation']),
      'cross-diag1.csv', {'cell': row['cell'], 'mode': row['mode']}, None,
      ['p50_us'], 'first', '{:.1f}')
    D('x.diag.{}.{}_{}_p99'.format(row['cell'], row['mode'], row['operation']),
      'cross-diag1.csv', {'cell': row['cell'], 'mode': row['mode']}, None,
      ['p99_us'], 'first', '{:.1f}')
for row in TABLES['cross-native.csv']:
    D('x.nat.{}.p50'.format(row['cell']), 'cross-native.csv',
      {'cell': row['cell']}, None, ['native_p50'], 'first', '{:.1f}')
    D('x.nat.{}.p99'.format(row['cell']), 'cross-native.csv',
      {'cell': row['cell']}, None, ['native_p99'], 'first', '{:.1f}')
    D('x.nat.{}.dist_p50'.format(row['cell']), 'cross-native.csv',
      {'cell': row['cell']}, None, ['dist_p50'], 'first', '{:.1f}')
    D('x.nat.{}.dist_p99'.format(row['cell']), 'cross-native.csv',
      {'cell': row['cell']}, None, ['dist_p99'], 'first', '{:.1f}')
for key, file, row, col in (
    ('fix.q1_gm16_dist', 'cross-diag1.csv', {'cell': 'get_many_c16', 'mode': 'interrupt'}, 'calls_per_second'),
    ('fix.q1_gm16_nat', 'cross-native.csv', {'cell': 'get_many_c16'}, 'native_calls_s'),
    ('fix.q1_gm16_dist_p50', 'cross-diag1.csv', {'cell': 'get_many_c16', 'mode': 'interrupt'}, 'p50_us'),
    ('fix.q1_gm16_dist_p99', 'cross-diag1.csv', {'cell': 'get_many_c16', 'mode': 'interrupt'}, 'p99_us'),
    ('fix.q1_gm16_nat_p50', 'cross-native.csv', {'cell': 'get_many_c16'}, 'native_p50'),
    ('fix.q1_gm16_nat_p99', 'cross-native.csv', {'cell': 'get_many_c16'}, 'native_p99')):
    fmt = '{:.0f}' if key in ('fix.q1_gm16_dist', 'fix.q1_gm16_nat') else '{:.1f}'
    D(key, file, row, None, [col], 'first', fmt, group=(fmt == '{:.0f}'))
D('x.other.r16_p50_min', 'cross-1kib.csv', {'profile': 'read'}, None, ['p50_us'], 'min', '{:.1f}')
# external other-store min/max excluding valkey* (need explicit query via where_in below)
EXT = ['garnet', 'kvrocks', 'cassandra', 'tikv', 'foundationdb']
D('x.other.r16_excl_p50_min', 'cross-1kib.csv', None,
  {'store': EXT, 'profile': ['read']}, ['p50_us'], 'min', '{:.1f}')
D('x.other.r16_excl_p50_max', 'cross-1kib.csv', None,
  {'store': EXT, 'profile': ['read']}, ['p50_us'], 'max', '{:.1f}')
D('x.other.g16_excl_p50_min', 'cross-1kib.csv', None,
  {'store': EXT, 'profile': ['get_many']}, ['p50_us'], 'min', '{:.1f}')
D('x.other.g16_excl_p50_max', 'cross-1kib.csv', None,
  {'store': EXT, 'profile': ['get_many']}, ['p50_us'], 'max', '{:.1f}')
for key, base, fmt, scale in (
        ('rd.x.dist_rd_p50', 'x.diag.read_c16.interrupt_read_p50', '{:.0f}', None),
        ('rd.x.dist_rd_p99', 'x.diag.read_c16.interrupt_read_p99', '{:.0f}', None),
        ('rd.x.poll_rd_p50', 'x.diag.read_c16.polled_read_p50', '{:.0f}', None),
        ('rd.x.poll_rd_p99', 'x.diag.read_c16.polled_read_p99', '{:.0f}', None),
        ('rd.x.valkey_rdma_rd_p50', 'x.1k.valkey_rdma.read_p50', '{:.0f}', None),
        ('rd.x.valkey_rdma_rd_p99', 'x.1k.valkey_rdma.read_p99', '{:.0f}', None),
        ('rd.x.valkey_tcp_rd_p50', 'x.1k.valkey_tcp.read_p50', '{:.0f}', None),
        ('rd.x.valkey_tcp_rd_p99', 'x.1k.valkey_tcp.read_p99', '{:.0f}', None),
        ('rd.x.other_rd_p50_min', 'x.other.r16_excl_p50_min', '{:.0f}', None),
        ('rd.x.other_rd_p50_max', 'x.other.r16_excl_p50_max', '{:.0f}', None),
        ('rd.x.dist_wr_p50', 'x.diag.put_c16.interrupt_put_p50', '{:.0f}', None),
        ('rd.x.dist_wr_p99', 'x.diag.put_c16.interrupt_put_p99', '{:.0f}', None),
        ('rd.x.valkey_rdma_wr_p50', 'x.1k.valkey_rdma.put_p50', '{:.0f}', None),
        ('rd.x.valkey_rdma_wr_p99', 'x.1k.valkey_rdma.put_p99', '{:.0f}', None),
        ('rd.x.valkey_tcp_wr_p50', 'x.1k.valkey_tcp.put_p50', '{:.0f}', None),
        ('rd.x.valkey_tcp_wr_p99', 'x.1k.valkey_tcp.put_p99', '{:.0f}', None),
        ('rd.x.garnet_wr_p50', 'x.1k.garnet.put_p50', '{:.0f}', None),
        ('rd.x.garnet_wr_p99_ms', 'x.1k.garnet.put_p99', '{:.1f}', 1e-3),
        ('rd.x.dist_gm_p50', 'x.diag.get_many_c16.interrupt_get_many_p50', '{:.0f}', None),
        ('rd.x.dist_gm_p99', 'x.diag.get_many_c16.interrupt_get_many_p99', '{:.0f}', None),
        ('rd.x.other_gm_p50_min', 'x.other.g16_excl_p50_min', '{:.0f}', None),
        ('rd.x.other_gm_p50_max', 'x.other.g16_excl_p50_max', '{:.0f}', None),
        ('rd.x.nat_gm_p50', 'x.nat.get_many_c16.p50', '{:.0f}', None),
        ('rd.x.nat_gm_p99', 'x.nat.get_many_c16.p99', '{:.0f}', None),
):
    clone(key, base, fmt, scale)

# ------------------------------------------------------------------ pack rehearsal and fill
PRF = 'pack-rehearsal.csv'
PDIST = 'pack-dist.csv'
D('packrun.cycles', PRF, None, None, ['cycles'], 'first', '{:.0f}')
D('packrun.fill_first', PRF, None, None, ['fill_first'], 'first', '{:.1f}', group=True)
D('packrun.fill_last', PRF, None, None, ['fill_last'], 'first', '{:.1f}', group=True)
D('packrun.elapsed_first', PRF, None, None, ['elapsed_first'], 'first', '{:.1f}')
D('packrun.elapsed_last', PRF, None, None, ['elapsed_last'], 'first', '{:.1f}')
D('packrun.reopen_first', PRF, None, None, ['reopen_first'], 'first', '{:.1f}')
D('packrun.reopen_last', PRF, None, None, ['reopen_last'], 'first', '{:.1f}')
D('packrun.owner_device_gb', PRF, None, None, ['owner_device_gb'], 'first', '{:.2f}')
D('packrun.values_mb', PRF, None, None, ['values_mb'], 'first', '{:.2f}')
D('packrun.owner_bpb', PRF, None, None, ['owner_bpb'], 'first', '{:.2f}')
D('packrun.coord_device_gb', PRF, None, None, ['coord_device_gb'], 'first', '{:.2f}')
D('packrun.coord_bpb', PRF, None, None, ['coord_bpb'], 'first', '{:.2f}')
D('packrun.owner_reads', PRF, None, None, ['owner_reads'], 'first', '{:.0f}')
D('packrun.cached_start_kb', PRF, None, None, ['owner_cached_start_kb'], 'first', '{:.0f}', group=True)
D('packrun.cached_end_kb', PRF, None, None, ['owner_cached_end_kb'], 'first', '{:.0f}', group=True)
D('packdist.fill_k', PDIST, {'workload': 'read-c16'}, None,
  ['fill_ops_per_second'], 'first', '{:.0f}', scale=1e-3)
D('packdist.reopen_min', PDIST, None, None, ['reopen_s'], 'min', '{:.2f}')
D('packdist.reopen_max', PDIST, None, None, ['reopen_s'], 'max', '{:.2f}')
D('packdist.read16_k', PDIST, {'workload': 'read-c16'}, None,
  ['ops_per_second'], 'first', '{:.0f}', scale=1e-3)
D('packdist.read16_p50', PDIST, {'workload': 'read-c16'}, None, ['p50_us'], 'first', '{:.0f}', group=True)
D('packdist.read16_p99', PDIST, {'workload': 'read-c16'}, None, ['p99_us'], 'first', '{:.0f}', group=True)
D('packdist.read64_k', PDIST, {'workload': 'read-c64'}, None,
  ['ops_per_second'], 'first', '{:.0f}', scale=1e-3)
D('packdist.read64_p50', PDIST, {'workload': 'read-c64'}, None, ['p50_us'], 'first', '{:.0f}', group=True)
D('packdist.read64_p99', PDIST, {'workload': 'read-c64'}, None, ['p99_us'], 'first', '{:.0f}', group=True)
D('packdist.read16_off_k', PDIST, {'workload': 'read-c16-cacheoff'}, None,
  ['ops_per_second'], 'first', '{:.0f}', scale=1e-3)
D('packdist.read16_off_p50', PDIST, {'workload': 'read-c16-cacheoff'}, None,
  ['p50_us'], 'first', '{:.0f}', group=True)
D('packdist.read16_off_p99', PDIST, {'workload': 'read-c16-cacheoff'}, None,
  ['p99_us'], 'first', '{:.0f}', group=True)
D('packdist.read64_off_k', PDIST, {'workload': 'read-c64-cacheoff'}, None,
  ['ops_per_second'], 'first', '{:.0f}', scale=1e-3)
D('packdist.read64_off_p50', PDIST, {'workload': 'read-c64-cacheoff'}, None,
  ['p50_us'], 'first', '{:.0f}', group=True)
D('packdist.read64_off_p99', PDIST, {'workload': 'read-c64-cacheoff'}, None,
  ['p99_us'], 'first', '{:.0f}', group=True)
D('packdist.write64_k', PDIST, {'workload': 'write-c64'}, None,
  ['ops_per_second'], 'first', '{:.0f}', scale=1e-3)
D('packdist.write64_p50', PDIST, {'workload': 'write-c64'}, None, ['p50_us'], 'first', '{:.0f}', group=True)
D('packdist.write64_p99', PDIST, {'workload': 'write-c64'}, None, ['p99_us'], 'first', '{:.0f}', group=True)
D('packdist.hit', PDIST, {'workload': 'read-c16'}, None,
  ['owner_hit_ratio'], 'first', '{:.2f}')
D('packdist.hit_min', PDIST, None,
  {'workload': ['read-c16', 'read-c64', 'read-c16-cacheoff',
                'read-c64-cacheoff']}, ['owner_hit_ratio'], 'min', '{:.2f}')
D('packdist.residency_gb', PDIST, {'workload': 'read-c16'}, None,
  ['owner_cache_residency_bytes'], 'first', '{:.1f}', scale=1e-9)
D('packdist.residency_owner_gb', PDIST, {'workload': 'read-c16'}, None,
  ['owner_residency_per_owner_gb'], 'first', '{:.1f}')
D('packdist.footprint_bpb', PDIST, {'workload': 'write-c64'}, None,
  ['owner_footprint_bpb'], 'first', '{:.2f}')
D('packdist.footprint_exact', PDIST, {'workload': 'write-c64'}, None,
  ['owner_footprint_bpb'], 'first', '{:.3f}')
for tag, wl in (('read16', 'read-c16'), ('read64', 'read-c64'),
                ('read16_off', 'read-c16-cacheoff'),
                ('read64_off', 'read-c64-cacheoff'),
                ('write64', 'write-c64')):
    D('packdist.{}_p999'.format(tag), PDIST, {'workload': wl}, None,
      ['p999_us'], 'first', '{:.0f}', group=True)
PL1K = 'par-load-1k.csv'
for tag, col in (('unpacked_read16', 'dist'), ('unpacked_read64', 'dist'),
                 ('unpacked_write64', 'dist'), ('nat16_read16', 'nat16'),
                 ('nat16_read64', 'nat16'), ('nat48_read16', 'nat48'),
                 ('nat48_read64', 'nat48')):
    wl = ('write-c64' if 'write' in tag else
          ('read-c16' if tag.endswith('16') else 'read-c64'))
    D('packdist.{}'.format(tag), PL1K, {'workload': wl}, None, [col],
      'first', '{:.0f}', group=True)
D('packdist.unpacked_p99_c16', PL1, {'workload': 'read-c16'}, None,
  ['dist_p99'], 'first', '{:.0f}', group=True)
D('packdist.unpacked_p99_c64', PL1, {'workload': 'read-c64'}, None,
  ['dist_p99'], 'first', '{:.0f}', group=True)
D('packdist.nat16_p99_c16', PL1, {'workload': 'read-c16'}, None,
  ['n16_p99'], 'first', '{:.0f}', group=True)
D('packdist.nat16_p99_c64', PL1, {'workload': 'read-c64'}, None,
  ['n16_p99'], 'first', '{:.0f}', group=True)
D('packdist.unpacked_write64_p50', PL1, {'workload': 'write-c64'}, None,
  ['dist_p50'], 'first', '{:.0f}', group=True)
D('packdist.unpacked_write64_p99', PL1, {'workload': 'write-c64'}, None,
  ['dist_p99'], 'first', '{:.0f}', group=True)
RATIO_OF('packdist.read16_gain', PDIST,
         SEL({'workload': 'read-c16'}, cols=['ops_per_second']),
         SEL({'file': PL1K, 'workload': 'read-c16'}, cols=['dist']), '{:.1f}')
RATIO_OF('packdist.read64_gain', PDIST,
         SEL({'workload': 'read-c64'}, cols=['ops_per_second']),
         SEL({'file': PL1K, 'workload': 'read-c64'}, cols=['dist']), '{:.1f}')
RATIO_OF('packdist.read16_vs_nat16', PDIST,
         SEL({'workload': 'read-c16'}, cols=['ops_per_second']),
         SEL({'file': PL1K, 'workload': 'read-c16'}, cols=['nat16']), '{:.2f}')
RATIO_OF('packdist.read64_vs_nat16', PDIST,
         SEL({'workload': 'read-c64'}, cols=['ops_per_second']),
         SEL({'file': PL1K, 'workload': 'read-c64'}, cols=['nat16']), '{:.2f}')
RATIO_OF('packdist.read16_vs_nat48', PDIST,
         SEL({'workload': 'read-c16'}, cols=['ops_per_second']),
         SEL({'file': PL1K, 'workload': 'read-c16'}, cols=['nat48']), '{:.2f}')
RATIO_OF('packdist.read64_vs_nat48', PDIST,
         SEL({'workload': 'read-c64'}, cols=['ops_per_second']),
         SEL({'file': PL1K, 'workload': 'read-c64'}, cols=['nat48']), '{:.2f}')
RATIO_OF('packdist.read16_host_vs_nat16', PDIST,
         SEL({'workload': 'read-c16'}, cols=['per_host_ops_per_second']),
         SEL({'file': PL1K, 'workload': 'read-c16'}, cols=['nat16']), '{:.2f}')
RATIO_OF('packdist.read64_host_vs_nat16', PDIST,
         SEL({'workload': 'read-c64'}, cols=['per_host_ops_per_second']),
         SEL({'file': PL1K, 'workload': 'read-c64'}, cols=['nat16']), '{:.3f}')
RATIO_OF('packdist.write64_ratio', PDIST,
         SEL({'workload': 'write-c64'}, cols=['ops_per_second']),
         SEL({'file': PL1K, 'workload': 'write-c64'}, cols=['dist']), '{:.2f}')
RATIO_OF('packdist.fill_ratio', PDIST,
         SEL({'workload': 'read-c16'}, cols=['fill_ops_per_second']),
         SEL({'file': 'par-fill.csv', 'backend': 'dist 1+5',
              'size': '1 KiB'}, cols=['fill_entries_s']), '{:.2f}')
RATIO_OF('packdist.footprint_ratio', PDIST,
         SEL({'workload': 'write-c64'}, cols=['owner_footprint_bpb']),
         SEL({'file': 'par-footprint.csv'}, cols=['write_ratio_lo']), '{:.2f}')
PCT('packdist.read16_cache_pct', PDIST,
    SEL({'workload': 'read-c16'}, cols=['ops_per_second']),
    SEL({'workload': 'read-c16-cacheoff'}, cols=['ops_per_second']), '{:+.1f}')
PCT('packdist.read64_cache_pct', PDIST,
    SEL({'workload': 'read-c64'}, cols=['ops_per_second']),
    SEL({'workload': 'read-c64-cacheoff'}, cols=['ops_per_second']), '{:+.1f}')
PN = 'pack-native.csv'
D('packnat.fill_4k_k', PN, {'value_size': 4096, 'workload': 'read-c16'}, None,
  ['fill_ops_per_second'], 'first', '{:.0f}', scale=1e-3)
D('packnat.fill_16k_k', PN, {'value_size': 16384, 'workload': 'read-c16'}, None,
  ['fill_ops_per_second'], 'first', '{:.0f}', scale=1e-3)
D('packnat.read4k_c64_k', PN, {'value_size': 4096, 'workload': 'read-c64'}, None,
  ['ops_per_second'], 'first', '{:.0f}', scale=1e-3)
D('packnat.write4k_c64_k', PN, {'value_size': 4096, 'workload': 'write-c64'}, None,
  ['ops_per_second'], 'first', '{:.0f}', scale=1e-3)
D('packnat.mix4k_c16_k', PN, {'value_size': 4096, 'workload': 'mix50-c16'}, None,
  ['ops_per_second'], 'first', '{:.0f}', scale=1e-3)
D('packnat.read4k_c64_p50', PN, {'value_size': 4096, 'workload': 'read-c64'}, None,
  ['p50_us'], 'first', '{:.0f}')
D('packnat.read4k_c64_p99', PN, {'value_size': 4096, 'workload': 'read-c64'}, None,
  ['p99_us'], 'first', '{:.0f}')
D('packnat.write4k_c64_p50', PN, {'value_size': 4096, 'workload': 'write-c64'}, None,
  ['p50_us'], 'first', '{:.0f}')
D('packnat.write4k_c64_p99', PN, {'value_size': 4096, 'workload': 'write-c64'}, None,
  ['p99_us'], 'first', '{:.0f}')
D('packnat.mix4k_c16_p50', PN, {'value_size': 4096, 'workload': 'mix50-c16'}, None,
  ['p50_us'], 'first', '{:.0f}')
D('packnat.mix4k_c16_p99', PN, {'value_size': 4096, 'workload': 'mix50-c16'}, None,
  ['p99_us'], 'first', '{:.0f}')
D('packnat.reopen_4k_min', PN, {'value_size': 4096}, None, ['reopen_s'], 'min', '{:.1f}')
D('packnat.reopen_4k_max', PN, {'value_size': 4096}, None, ['reopen_s'], 'max', '{:.1f}')
D('packnat.cache_4k_min', PN, {'value_size': 4096}, None, ['owner_cache_bytes'], 'min', '{:.1f}', scale=1e-9)
D('packnat.cache_4k_max', PN, {'value_size': 4096}, None, ['owner_cache_bytes'], 'max', '{:.1f}', scale=1e-9)
D('packnat.cache_16k_min', PN, {'value_size': 16384}, None, ['owner_cache_bytes'], 'min', '{:.1f}', scale=1e-9)
D('packnat.cache_16k_max', PN, {'value_size': 16384}, None, ['owner_cache_bytes'], 'max', '{:.1f}', scale=1e-9)
D('packnat.hit_16k_min', PN, {'value_size': 16384},
  {'workload': ['read-c16', 'read-c64']}, ['owner_hit_ratio'], 'min', '{:.2f}')
D('packnat.hit_16k_max', PN, {'value_size': 16384},
  {'workload': ['read-c16', 'read-c64']}, ['owner_hit_ratio'], 'max', '{:.2f}')
D('packnat.footprint_4k', PN, {'value_size': 4096, 'workload': 'write-c64'}, None,
  ['owner_footprint_bpb'], 'first', '{:.3f}')
D('packnat.footprint_16k', PN, {'value_size': 16384, 'workload': 'write-c64'}, None,
  ['owner_footprint_bpb'], 'first', '{:.3f}')
D('packnat.read16k_c64_k', PN, {'value_size': 16384, 'workload': 'read-c64'}, None,
  ['ops_per_second'], 'first', '{:.0f}', scale=1e-3)

# ------------------------------------------------------------------ rounded prose macros
def clone(key, base, fmt=None, scale=None):
    base_spec = next(s for s in SPECS if s['key'] == base)
    spec = {k: v for k, v in base_spec.items() if k != 'key'}
    spec['key'] = key
    if fmt is not None:
        spec['fmt'] = fmt
    if scale is not None:
        spec['scale'] = scale
    spec.pop('group', None)
    SPECS.append(spec)
    return key


def mean_d(key, file, workloads, cols, fmt='{:.0f}', group=True):
    spec = {'key': key, 'file': file, 'where': {},
            'where_in': {'workload': workloads}, 'cols': cols,
            'agg': 'mean', 'fmt': fmt}
    if group:
        spec['group'] = True
    SPECS.append(spec)
    return key


for key, base, fmt, scale in (
        ('rd.q1.read_ratio_min', 'q1.read_ratio_min', '{:.1f}', None),
        ('rd.q1.read_ratio_max', 'q1.read_ratio_max', '{:.1f}', None),
        ('rd.q1.put_ratio_min', 'q1.put_ratio_min', '{:.1f}', None),
        ('rd.q1.put_ratio_max', 'q1.put_ratio_max', '{:.1f}', None),
        ('rd.q1.read8_ratio_min', 'q1.read8_ratio_min', '{:.1f}', None),
        ('rd.q1.read8_ratio_max', 'q1.read8_ratio_max', '{:.1f}', None),
        ('rd.q1.nat_read_p50_min', 'q1.nat_read_p50_min', '{:.1f}', None),
        ('rd.q1.nat_read_p50_max', 'q1.nat_read_p50_max', '{:.1f}', None),
        ('rd.q1.dist_read_p50_min', 'q1.dist_read_p50_min', '{:.0f}', None),
        ('rd.q1.dist_read_p50_max', 'q1.dist_read_p50_max', '{:.0f}', None),
        ('rd.q1.dist_read_p99_2o_min', 'q1.dist_read_p99_2o_min', '{:.0f}', None),
        ('rd.q1.dist_read_p99_2o_max', 'q1.dist_read_p99_2o_max', '{:.0f}', None),
        ('rd.q1.dist_read_p99_1o_min', 'q1.dist_read_p99_1o_min', '{:.0f}', None),
        ('rd.q1.dist_read_p99_1o_max', 'q1.dist_read_p99_1o_max', '{:.0f}', None),
        ('rd.q1.nat_read8_p50_min', 'q1.nat_read8_p50_min', '{:.1f}', None),
        ('rd.q1.nat_read8_p50_max', 'q1.nat_read8_p50_max', '{:.1f}', None),
        ('rd.q1.dist_read8_p50_min', 'q1.dist_read8_p50_min', '{:.0f}', None),
        ('rd.q1.dist_read8_p50_max', 'q1.dist_read8_p50_max', '{:.0f}', None),
        ('rd.q1.dist_put_p50_min', 'q1.dist_put_p50_min', '{:.0f}', None),
        ('rd.q1.dist_put_p50_max', 'q1.dist_put_p50_max', '{:.0f}', None),
        ('rd.q1.nat_put8_p50_min', 'q1.nat_put8_p50_min', '{:.1f}', None),
        ('rd.q1.nat_put8_p50_max', 'q1.nat_put8_p50_max', '{:.1f}', None),
        ('rd.q1.dist_put8_p50_min', 'q1.dist_put8_p50_min', '{:.0f}', None),
        ('rd.q1.dist_put8_p50_max', 'q1.dist_put8_p50_max', '{:.0f}', None),
        ('rd.q1.getmany_ratio_min', 'q1.getmany_ratio_min', '{:.1f}', None),
        ('rd.q1.getmany_ratio_max', 'q1.getmany_ratio_max', '{:.1f}', None),
        ('rd.q1.nat_getmany_p50_1k', 'q1.nat_getmany_p50_1k', '{:.0f}', None),
        ('rd.q1.dist_getmany_p50_1k_o1', 'q1.dist_getmany_p50_1k_o1', '{:.0f}', None),
        ('rd.q1.dist_getmany_p50_1k_o5', 'q1.dist_getmany_p50_1k_o5', '{:.0f}', None),
        ('rd.q1.nat_getmany_calls_1k_k', 'q1.nat_getmany_calls_1k', '{:.0f}', 1e-3),
        ('rd.q1.dist_getmany_calls_1k_o1_k', 'q1.dist_getmany_calls_1k_o1', '{:.1f}', 1e-3),
        ('rd.q1.dist_getmany_calls_1k_o3_k', 'q1.dist_getmany_calls_1k_o3', '{:.1f}', 1e-3),
        ('rd.own.dev_w1_min_pct', 'own.dev_w1_min', '{:.0f}', 100),
        ('rd.own.dev_w1_max_pct', 'own.dev_w1_max', '{:.0f}', 100),
        ('rd.gap.read_api_5o', 'gap.read_api_5o', '{:.0f}', None),
        ('rd.gap.read_cq_5o', 'gap.read_cq_5o', '{:.0f}', None),
        ('rd.gap.read_client_5o', 'gap.read_client_5o', '{:.1f}', None),
        ('rd.gap.read_api_1o', 'gap.read_api_1o', '{:.0f}', None),
        ('rd.gap.read_cq_1o', 'gap.read_cq_1o', '{:.0f}', None),
        ('rd.gap.read_engine_1o', 'gap.read_engine_1o', '{:.1f}', None),
        ('rd.gap.read_engine_5o', 'gap.read_engine_5o', '{:.1f}', None),
        ('rd.gap.read8_api', 'gap.read8_api', '{:.0f}', None),
        ('rd.gap.read8_cq', 'gap.read8_cq', '{:.0f}', None),
        ('rd.gap.read8_engine', 'gap.read8_engine', '{:.1f}', None),
        ('rd.gap.q6_api', 'gap.q6_api', '{:.0f}', None),
        ('rd.gap.q6_cq', 'gap.q6_cq', '{:.0f}', None),
        ('rd.gap.q6_engine', 'gap.q6_engine', '{:.1f}', None),
        ('rd.q1.read8_p99_max', 'q1.nat_read8_p99_max', '{:.1f}', None),
        ('rd.fix.floor_read_qd1_int_p50', 'fix.floor_read_qd1_int_p50', '{:.0f}', None),
        ('rd.fix.floor_read_qd1_poll_p50', 'fix.floor_read_qd1_poll_p50_lo', '{:.0f}', None),
        ('rd.fix.trace_target_lo', 'fix.trace_target_lo', '{:.1f}', None),
        ('rd.fix.trace_target_hi', 'fix.trace_target_hi', '{:.1f}', None),
        ('rd.fix.trace_host_int_lo', 'fix.trace_host_int_lo', '{:.0f}', None),
        ('rd.fix.trace_host_int_hi', 'fix.trace_host_int_hi', '{:.0f}', None),
        ('rd.fix.trace_host_poll_lo', 'fix.trace_host_poll_lo', '{:.0f}', None),
        ('rd.fix.trace_host_poll_hi', 'fix.trace_host_poll_hi', '{:.0f}', None),
        ('rd.fix.read_residual_lo', 'fix.read_residual_lo', '{:.1f}', None),
        ('rd.fix.read_residual_hi', 'fix.read_residual_hi', '{:.1f}', None),
        ('rd.fix.diag_put_p50_int', 'fix.diag_put_p50_int', '{:.0f}', None),
        ('rd.fix.put_engine_int', 'fix.put_engine_int', '{:.0f}', None),
        ('rd.fix.poll_read_gain', 'fix.poll_read_gain', '{:.0f}', None),
        ('rd.fix.poll_read_int_k', 'fix.poll_read_int', '{:.1f}', 1e-3),
        ('rd.fix.poll_read_poll_k', 'fix.poll_read_poll', '{:.1f}', 1e-3),
        ('rd.fix.poll_read_p50_int', 'fix.poll_read_p50_int', '{:.0f}', None),
        ('rd.fix.poll_read_p50_poll', 'fix.poll_read_p50_poll', '{:.0f}', None),
        ('rd.fix.poll_read_p99_int', 'fix.poll_read_p99_int', '{:.0f}', None),
        ('rd.fix.poll_read_p99_poll', 'fix.poll_read_p99_poll', '{:.0f}', None),
        ('rd.fix.poll_read_p999_int', 'fix.poll_read_p999_int', '{:.0f}', None),
        ('rd.fix.poll_read_p999_poll', 'fix.poll_read_p999_poll', '{:.0f}', None),
        ('rd.fix.poll_gm_int_k', 'fix.poll_gm_int', '{:.1f}', 1e-3),
        ('rd.fix.poll_gm_poll_k', 'fix.poll_gm_poll', '{:.1f}', 1e-3),
        ('rd.fix.poll_gm_p50_int', 'fix.poll_gm_p50_int', '{:.0f}', None),
        ('rd.fix.poll_gm_p50_poll', 'fix.poll_gm_p50_poll', '{:.0f}', None),
        ('rd.fix.poll_gm_p99_int', 'fix.poll_gm_p99_int', '{:.0f}', None),
        ('rd.fix.poll_gm_p99_poll', 'fix.poll_gm_p99_poll', '{:.0f}', None),
        ('rd.fix.xdiag_read16_int_k', 'fix.xdiag_read16_int_rate', '{:.0f}', 1e-3),
        ('rd.fix.xdiag_read16_poll_k', 'fix.xdiag_read16_poll_rate', '{:.0f}', 1e-3),
        ('rd.fix.xdiag_put16_int_k', 'fix.xdiag_put16_int_rate', '{:.0f}', 1e-3),
        ('rd.fix.xdiag_put16_poll_k', 'fix.xdiag_put16_poll_rate', '{:.0f}', 1e-3),
        ('rd.fix.xdiag_gm16_int_k', 'fix.xdiag_gm16_int_rate', '{:.1f}', 1e-3),
        ('rd.fix.xdiag_gm16_poll_k', 'fix.xdiag_gm16_poll_rate', '{:.1f}', 1e-3),
        ('rd.fix.pub_serial_k', 'fix.pub_serial', '{:.1f}', 1e-3),
        ('rd.fix.pub_parallel_k', 'fix.pub_parallel', '{:.1f}', 1e-3),
        ('rd.fix.pub_nat_k', 'fix.pub_nat', '{:.0f}', 1e-3),
        ('rd.fix.pub_gain', 'fix.pub_gain', '{:.0f}', None),
        ('rd.fix.pub_p99_serial', 'fix.pub_p99_serial', '{:.0f}', None),
        ('rd.fix.pub_p99_parallel', 'fix.pub_p99_parallel', '{:.0f}', None),
        ('rd.fix.pub_nat_ratio', 'fix.pub_nat_ratio', '{:.1f}', None),
        ('rd.fix.q5b_serial_k', 'fix.q5b_serial', '{:.1f}', 1e-3),
        ('rd.fix.q5b_parallel_k', 'fix.q5b_parallel', '{:.1f}', 1e-3),
        ('rd.fix.q5b_nat_k', 'fix.q5b_nat', '{:.1f}', 1e-3),
        ('rd.fix.q5b_serial_p99', 'fix.q5b_serial_p99', '{:.0f}', None),
        ('rd.fix.q5b_parallel_p99', 'fix.q5b_parallel_p99', '{:.0f}', None),
        ('rd.fix.pub16_gain', 'fix.pub16_gain', '{:.0f}', None),
        ('rd.fix.spin_gain', 'fix.spin_gain', '{:.1f}', None),
        ('rd.fix.spin_control_k', 'fix.spin_control', '{:.1f}', 1e-3),
        ('rd.fix.spin_arm_k', 'fix.spin_arm', '{:.1f}', 1e-3),
        ('rd.fix.spin_p50_control', 'fix.spin_p50_control', '{:.1f}', None),
        ('rd.fix.spin_p50_arm', 'fix.spin_p50_arm', '{:.1f}', None),
        ('rd.pack.pad_off_64', 'pack.pad_off_64', '{:.0f}', None),
        ('rd.pack.pad_off_1k', 'pack.pad_off_1k', '{:.0f}', None),
        ('rd.pack.lease_off_64', 'pack.lease_off_64', '{:.0f}', None),
        ('rd.pack.lease_on_64', 'pack.lease_on_64', '{:.1f}', None),
        ('rd.pack.lease_off_1k', 'pack.lease_off_1k', '{:.0f}', None),
        ('rd.pack.lease_on_1k', 'pack.lease_on_1k', '{:.1f}', None),
        ('rd.pack.ssd_off_64', 'pack.ssd_off_64', '{:.0f}', None),
        ('rd.pack.ssd_on_64', 'pack.ssd_on_64', '{:.1f}', None),
        ('rd.pack.ssd_off_1k', 'pack.ssd_off_1k', '{:.1f}', None),
        ('rd.pack.ssd_on_1k', 'pack.ssd_on_1k', '{:.1f}', None),
        ('rd.pack.ns_on_64', 'pack.ns_on_64', '{:.0f}', None),
        ('rd.pack.ops_off_64_k', 'pack.ops_off_64', '{:.1f}', 1e-3),
        ('rd.pack.ops_on_64_k', 'pack.ops_on_64', '{:.1f}', 1e-3),
        ('rd.pack.ops_off_1k_k', 'pack.ops_off_1k', '{:.1f}', 1e-3),
        ('rd.pack.ops_on_1k_k', 'pack.ops_on_1k', '{:.1f}', 1e-3),
        ('rd.pack.ops_off_100k_k', 'pack.ops_off_100k', '{:.1f}', 1e-3),
        ('rd.pack.ops_on_100k_k', 'pack.ops_on_100k', '{:.1f}', 1e-3),
        ('rd.fix.q2_1o_400_k', 'fix.q2_1o_400', '{:.0f}', 1e-3),
        ('rd.fix.q2_5o_400_k', 'fix.q2_5o_400', '{:.0f}', 1e-3),
        ('rd.fix.q2_nat_read_400_k', 'fix.q2_nat_read_400', '{:.0f}', 1e-3),
        ('rd.fix.q2_1o_800_k', 'fix.q2_1o_800', '{:.0f}', 1e-3),
        ('rd.fix.q2_5o_800_k', 'fix.q2_5o_800', '{:.0f}', 1e-3),
        ('rd.fix.q2_nat_read_800_k', 'fix.q2_nat_read_800', '{:.0f}', 1e-3),
        ('rd.fix.q2_put5_800_k', 'fix.q2_put5_800', '{:.0f}', 1e-3),
        ('rd.fix.q2_nat_put_800_k', 'fix.q2_nat_put_800', '{:.0f}', 1e-3),
        ('rd.fix.q2s_dist_read_k', 'fix.q2s_dist_read', '{:.0f}', 1e-3),
        ('rd.fix.q2s_dist_put_k', 'fix.q2s_dist_put', '{:.0f}', 1e-3),
        ('rd.fix.q2s_nat_read_k', 'fix.q2s_nat_read', '{:.0f}', 1e-3),
        ('rd.fix.q2s_nat_put_k', 'fix.q2s_nat_put', '{:.0f}', 1e-3),
        ('rd.q2.nat_rate_100k_k', 'q2.nat_rate_100k', '{:.1f}', 1e-3),
        ('rd.q2.dist_rate_100k_min_k', 'q2.dist_rate_100k_min', '{:.1f}', 1e-3),
        ('rd.q2.dist_rate_100k_max_k', 'q2.dist_rate_100k_max', '{:.1f}', 1e-3),
        ('rd.q2.dist_rej_min_k', 'q2.dist_rej_min', '{:.0f}', 1e-3),
        ('rd.q2.dist_rej_max_k', 'q2.dist_rej_max', '{:.0f}', 1e-3),
        ('rd.q2.nat_put_100k_k', 'q2.nat_put_100k', '{:.1f}', 1e-3),
        ('rd.q2.w1_put_100k_k', 'q2.w1_put_100k', '{:.1f}', 1e-3),
        ('rd.q2.nat_put_rej_100k_k', 'q2.nat_put_rej_100k', '{:.0f}', 1e-3),
        ('rd.q2.w1_put_rej_100k_k', 'q2.w1_put_rej_100k', '{:.0f}', 1e-3),
        ('rd.q5.nat_b32_c16_k', 'q5.nat_b32_c16', '{:.1f}', 1e-3),
        ('rd.q5.w1_b32_c16_k', 'q5.w1_b32_c16', '{:.1f}', 1e-3),
        ('rd.q5.w1_b32_c8_k', 'q5.w1_b32_c8', '{:.1f}', 1e-3),
        ('rd.q5.nat_b256_c16_k', 'q5.nat_b256_c16', '{:.1f}', 1e-3),
        ('rd.q5.w1_b256_c16_k', 'q5.w1_b256_c16', '{:.1f}', 1e-3),
        ('rd.q5.ratio_min', 'q5.ratio_min', '{:.1f}', None),
        ('rd.q5.ratio_max', 'q5.ratio_max', '{:.1f}', None),
        ('rd.fix.q5_c16_dist_k', 'fix.q5_c16_dist', '{:.1f}', 1e-3),
        ('rd.fix.q5_c16_nat_k', 'fix.q5_c16_nat', '{:.1f}', 1e-3),
        ('rd.fix.q5_c1_dist_k', 'fix.q5_c1_dist', '{:.1f}', 1e-3),
        ('rd.fix.q5_c1_nat_k', 'fix.q5_c1_nat', '{:.1f}', 1e-3),
        ('rd.q6.ratio_min', 'q6.ratio_min', '{:.1f}', None),
        ('rd.q6.ratio_max', 'q6.ratio_max', '{:.1f}', None),
        ('rd.q6.nat_ops_min_k', 'q6.nat_ops_min', '{:.0f}', 1e-3),
        ('rd.q6.nat_ops_max_k', 'q6.nat_ops_max', '{:.0f}', 1e-3),
        ('rd.q6.dist_ops_min_k', 'q6.dist_ops_min', '{:.1f}', 1e-3),
        ('rd.q6.dist_ops_max_k', 'q6.dist_ops_max', '{:.1f}', 1e-3),
        ('rd.q6.nat_commit_min', 'q6.nat_commit_min', '{:.0f}', None),
        ('rd.q6.nat_commit_max', 'q6.nat_commit_max', '{:.0f}', None),
        ('rd.q6.dist_commit_min', 'q6.dist_commit_min', '{:.0f}', None),
        ('rd.q6.dist_commit_max', 'q6.dist_commit_max', '{:.0f}', None),
        ('rd.q6.nat_commit_p50_min', 'q6.nat_commit_p50_min', '{:.0f}', None),
        ('rd.q6.nat_commit_p50_max', 'q6.nat_commit_p50_max', '{:.0f}', None),
        ('rd.q6.dist_commit_p50_min', 'q6.dist_commit_p50_min', '{:.0f}', None),
        ('rd.q6.dist_commit_p50_max', 'q6.dist_commit_p50_max', '{:.0f}', None),
        ('rd.q6.nat_get_p50_min', 'q6.nat_get_p50_min', '{:.1f}', None),
        ('rd.q6.nat_get_p50_max', 'q6.nat_get_p50_max', '{:.1f}', None),
        ('rd.q6.dist_get_p50_min', 'q6.dist_get_p50_min', '{:.0f}', None),
        ('rd.q6.dist_get_p50_max', 'q6.dist_get_p50_max', '{:.0f}', None),
        ('rd.q6.nat_get_p99_min', 'q6.nat_get_p99_min', '{:.1f}', None),
        ('rd.q6.nat_get_p99_max', 'q6.nat_get_p99_max', '{:.1f}', None),
        ('rd.q6.dist_get_p99_min', 'q6.dist_get_p99_min', '{:.0f}', None),
        ('rd.q6.dist_get_p99_max', 'q6.dist_get_p99_max', '{:.0f}', None),
        ('rd.q6.nat_resp_p99_min_ms', 'q6.nat_resp_p99_min_ms', '{:.1f}', None),
        ('rd.q6.nat_resp_p99_max_ms', 'q6.nat_resp_p99_max_ms', '{:.1f}', None),
        ('rd.q6.dist_resp_p99_min_ms', 'q6.dist_resp_p99_min_ms', '{:.1f}', None),
        ('rd.q6.dist_resp_p99_max_ms', 'q6.dist_resp_p99_max_ms', '{:.1f}', None),
        ('rd.fix.q6r_c1_dist_k', 'fix.q6r_c1_dist', '{:.1f}', 1e-3),
        ('rd.fix.q6r_c1_nat_k', 'fix.q6r_c1_nat', '{:.0f}', 1e-3),
        ('rd.fix.q6r_c8_dist_k', 'fix.q6r_c8_dist', '{:.1f}', 1e-3),
        ('rd.fix.q6r_c8_nat_k', 'fix.q6r_c8_nat', '{:.0f}', 1e-3),
        ('rd.fix.q6r_c1_ratio', 'fix.q6r_c1_ratio', '{:.1f}', None),
        ('rd.fix.q6r_c8_ratio', 'fix.q6r_c8_ratio', '{:.1f}', None),
        ('rd.fix.q6r_c8_get_p99_dist', 'fix.q6r_c8_get_p99_dist', '{:.0f}', None),
        ('rd.fix.q6r_c8_get_p99_nat', 'fix.q6r_c8_get_p99_nat', '{:.1f}', None),
        ('rd.fix.q6_dist_k', 'fix.q6_dist', '{:.1f}', 1e-3),
        ('rd.fix.q6_nat_k', 'fix.q6_nat', '{:.1f}', 1e-3),
        ('rd.fix.q6_get_p50_dist', 'fix.q6_get_dist', '{:.0f}', None),
        ('rd.fix.q6_get_p50_nat', 'fix.q6_get_nat', '{:.1f}', None),
        ('rd.par.owner_total_gb', 'par.owner_total_gb', '{:.0f}', None),
        ('rd.par.values_gb', 'par.values_gb', '{:.0f}', None),
        ('rd.par.owner_cap_gb', 'par.owner_cap_gb', '{:.0f}', None),
        ('rd.par.perhost_best', 'par.perhost_best', '{:.2f}', None),
        ('rd.par.perhost_worst', 'par.perhost_worst', '{:.3f}', None),
        ('rd.par.r64_read_c1', 'par.ratio_read64k_c1', '{:.1f}', None),
        ('rd.par.r64_read_c16', 'par.ratio_read64k_c16', '{:.1f}', None),
        ('rd.par.r64_read_c64', 'par.ratio_read64k_c64', '{:.1f}', None),
        ('rd.par.r64_over_c64', 'par.ratio_over64k_c64', '{:.1f}', None),
        ('rd.par.r64_mix_c16', 'par.ratio_mix64k_c16', '{:.1f}', None),
        ('rd.par.r64_read_c256', 'par.ratio_read64k_c256', '{:.2f}', None),
        ('rd.par.r1_read_c1', 'par.r_read1k_c1', '{:.2f}', None),
        ('rd.par.r1_read_c16', 'par.r_read1k_c16', '{:.2f}', None),
        ('rd.par.r1_read_c64', 'par.ratio_read1k_c64', '{:.2f}', None),
        ('rd.par.r1_read_c256', 'par.ratio_read1k_c256', '{:.2f}', None),
        ('rd.par.r1_over_c64', 'par.ratio_write1k_c64', '{:.2f}', None),
        ('rd.par.r48_over_c64', 'par.ratio48_over64k_c64', '{:.1f}', None),
        ('rd.par.r48_mix_c16', 'par.ratio48_mix64k_c16', '{:.1f}', None),
        ('rd.par.dev_1k_c1', 'par.dev_1k_c1', '{:.2f}', None),
        ('rd.par.dev_1k_c64', 'par.dev_1k_c64', '{:.2f}', None),
        ('rd.par.write_ratio_lo', 'par.write_ratio_lo', '{:.1f}', None),
        ('rd.par.write_ratio_hi', 'par.write_ratio_hi', '{:.1f}', None),
        ('rd.par.kib_per_value', 'par.kib_per_value', '{:.1f}', None),
        ('rd.par.ctrl_dev_gb', 'par.ctrl_dev_gb', '{:.0f}', None),
        ('rd.par.ctrl_values_gb', 'par.ctrl_values_gb', '{:.1f}', None),
        ('rd.par.ctrl_ratio', 'par.ctrl_ratio', '{:.1f}', None),
        ('rd.par.values64_per_owner_gb', 'par.values64_per_owner_gb', '{:.0f}', None),
        ('rd.par.nat16_ratio', 'par.nat16_ratio', '{:.1f}', None),
        ('rd.par.nat16_gb', 'par.nat16_gb', '{:.0f}', None),
        ('rd.par.nat48_ratio', 'par.nat48_ratio', '{:.1f}', None),
        ('rd.par.nat48_gb', 'par.nat48_gb', '{:.0f}', None),
        ('rd.par.hit_nat16_64k_lo', 'par.hit_nat16_64k_lo', '{:.2f}', None),
        ('rd.par.hit_nat16_64k_hi', 'par.hit_nat16_64k_hi', '{:.2f}', None),
        ('rd.par.hit_nat48_1k_lo', 'par.hit_nat48_1k_lo', '{:.2f}', None),
        ('rd.par.hit_nat48_1k_hi', 'par.hit_nat48_1k_hi', '{:.2f}', None),
        ('rd.par.hit_nat48_64k', 'par.hit_nat48_64k', '{:.2f}', None),
        ('rd.par.hit_64k', 'par.hit_64k', '{:.2f}', None),
        ('rd.par.fill_entries_dist1k_k', 'par.fill_entries_dist1k', '{:.0f}', 1e-3),
        ('rd.par.fill_entries_nat16_1k_k', 'par.fill_entries_nat16_1k', '{:.0f}', 1e-3),
        ('rd.par.fill_entries_dist64k_k', 'par.fill_entries_dist64k', '{:.1f}', 1e-3),
        ('rd.par.fill_entries_nat16_64k_k', 'par.fill_entries_nat16_64k', '{:.1f}', 1e-3),
        ('rd.par.fill_slow_1k', 'par.fill_slow_1k', '{:.1f}', None),
        ('rd.par.fill_speed_64k', 'par.fill_speed_64k', '{:.1f}', None),
        ('rd.par.reopen_ratio_1k', 'par.reopen_ratio_1k', '{:.1f}', None),
        ('rd.par.reopen_ratio_64k', 'par.reopen_ratio_64k', '{:.1f}', None),
        ('rd.par.reopen_dist_1k', 'par.reopen_dist_1k', '{:.1f}', None),
        ('rd.par.reopen_nat16_1k', 'par.reopen_nat16_1k', '{:.0f}', None),
        ('rd.par.reopen_dist_64k', 'par.reopen_dist_64k', '{:.1f}', None),
        ('rd.par.reopen_nat16_64k', 'par.reopen_nat16_64k', '{:.0f}', None),
        ('rd.par.reopen_max', 'par.reopen_max', '{:.0f}', None),
        ('rd.par.read1k_gain', 'par.read1k_gain_c16_c64', '{:.1f}', None),
        ('rd.par.dist_read1k_c256_k', 'par.dist_read1k_c256', '{:.1f}', 1e-3),
        ('rd.par.dist_read64k_c64_k', 'par.dist_read64k_c64', '{:.0f}', 1e-3),
        ('rd.par.p50_read64k_c64', 'par.p50_read64k_c64', '{:.0f}', None),
        ('rd.par.p99_mix64k_48_ms', 'par.p99_mix64k_48', '{:.1f}', 1e-3),
        ('rd.par.p99_mix64k_dist', 'par.p99_mix64k_dist', '{:.0f}', None),
        ('rd.par.p99_mix64k_dist_ms', 'par.p99_mix64k_dist', '{:.1f}', 1e-3),
        ('rd.par.p99_over64k_48_ms', 'par.p99_over64k_48', '{:.1f}', 1e-3),
        ('rd.par.p99_over64k_dist', 'par.p99_over64k_dist', '{:.0f}', None),
        ('rd.par.p99_over64k_dist_ms', 'par.p99_over64k_dist', '{:.1f}', 1e-3),
        ('rd.par.rep_dist_k4_c8_k', 'par.rep_dist_k4_c8', '{:.0f}', 1e-3),
        ('rd.par.rep_nat_k4_c8_k', 'par.rep_nat_k4_c8', '{:.0f}', 1e-3),
        ('rd.par.rep_dist_k4_c64_k', 'par.rep_dist_k4_c64', '{:.0f}', 1e-3),
        ('rd.par.rep_nat_k4_c64_k', 'par.rep_nat_k4_c64', '{:.0f}', 1e-3),
        ('rd.par.rep_dist_k16_c8_k', 'par.rep_dist_k16_c8', '{:.0f}', 1e-3),
        ('rd.par.rep_nat_k16_c8_k', 'par.rep_nat_k16_c8', '{:.0f}', 1e-3),
        ('rd.par.rep_dist_k16_c64_k', 'par.rep_dist_k16_c64', '{:.1f}', 1e-3),
        ('rd.par.rep_nat_k16_c64_k', 'par.rep_nat_k16_c64', '{:.0f}', 1e-3),
        ('rd.par.rep_nat_over_dist_k4_c8', 'par.rep_nat_over_dist_k4_c8', '{:.1f}', None),
        ('rd.par.rep_nat_over_dist_k4_c64', 'par.rep_nat_over_dist_k4_c64', '{:.1f}', None),
        ('rd.par.rep_nat_over_dist_k16_c8', 'par.rep_nat_over_dist_k16_c8', '{:.1f}', None),
        ('rd.par.rep_nat_over_dist_k16_c64', 'par.rep_nat_over_dist_k16_c64', '{:.1f}', None),
        ('rd.par.rep_get_gap', 'par.rep_get_gap', '{:.1f}', None),
        ('rd.packrun.owner_bpb', 'packrun.owner_bpb', '{:.1f}', None),
        ('rd.packrun.coord_bpb', 'packrun.coord_bpb', '{:.1f}', None),
        ('rd.packrun.owner_device_gb', 'packrun.owner_device_gb', '{:.1f}', None),
        ('rd.packrun.values_mb', 'packrun.values_mb', '{:.0f}', None),
        ('rd.packrun.coord_device_gb', 'packrun.coord_device_gb', '{:.1f}', None),
        ('rd.packrun.cached_start_kb', 'packrun.cached_start_kb', '{:.0f}', None),
        ('rd.packrun.cached_end_kb', 'packrun.cached_end_kb', '{:.0f}', None),
        ('rd.packrun.fill_first_k', 'packrun.fill_first', '{:.1f}', 1e-3),
        ('rd.packrun.fill_last_k', 'packrun.fill_last', '{:.1f}', 1e-3),
        ('rd.packrun.reopen_first', 'packrun.reopen_first', '{:.1f}', None),
        ('rd.packrun.reopen_last', 'packrun.reopen_last', '{:.1f}', None),
        ('rd.packdist.reopen_min', 'packdist.reopen_min', '{:.2f}', None),
        ('rd.packdist.reopen_max', 'packdist.reopen_max', '{:.2f}', None),
        ('rd.own.w1_rate_1k_k', 'own.w1_rate_1k', '{:.1f}', 1e-3),
        ('rd.own.w2_rate_1k_k', 'own.w2_rate_1k', '{:.1f}', 1e-3),
        ('rd.own.w3_rate_1k_k', 'own.w3_rate_1k', '{:.1f}', 1e-3),
        ('rd.fix.q2_inflight_min', 'fix.q2_inflight_min', '{:.1f}', None),
        ('rd.fix.q2_inflight_max', 'fix.q2_inflight_max', '{:.1f}', None),
        ('rd.q2.resp_min_ms', 'q2.resp_min_ms', '{:.1f}', None),
        ('rd.q2.resp_max_ms', 'q2.resp_max_ms', '{:.1f}', None),
        ('rd.own.read_w2_min', 'own.read_w2_min', '{:.1f}', None),
        ('rd.own.read_w2_max', 'own.read_w2_max', '{:.1f}', None),
        ('rd.own.q6_commit_w1_min', 'own.q6_commit_w1_min', '{:.0f}', None),
        ('rd.own.q6_commit_w1_max', 'own.q6_commit_w1_max', '{:.0f}', None),
        ('rd.own.q6_commit_w3_min', 'own.q6_commit_w3_min', '{:.0f}', None),
        ('rd.own.q6_commit_w3_max', 'own.q6_commit_w3_max', '{:.0f}', None),
        ('rd.own.getmany_w3_max', 'own.getmany_w3_max', '{:.1f}', None),
        ('rd.fix.q1_gm16_dist_k', 'fix.q1_gm16_dist', '{:.0f}', 1e-3),
        ('rd.fix.q1_gm16_nat_k', 'fix.q1_gm16_nat', '{:.0f}', 1e-3),
        ('rd.fix.q1_gm16_dist_p50', 'fix.q1_gm16_dist_p50', '{:.0f}', None),
        ('rd.fix.q1_gm16_nat_p50', 'fix.q1_gm16_nat_p50', '{:.0f}', None),
        ('rd.fix.q1_gm16_dist_p99', 'fix.q1_gm16_dist_p99', '{:.0f}', None),
        ('rd.fix.q1_gm16_nat_p99', 'fix.q1_gm16_nat_p99', '{:.0f}', None),
        ('rd.pack.ops_off_w3_1k_k', 'pack.w3.ops_off_1k', '{:.1f}', 1e-3),
        ('rd.pack.ops_on_w3_1k_k', 'pack.w3.ops_on_1k', '{:.1f}', 1e-3),
):
    clone(key, base, fmt, scale)
D('rd.q2.dist_p99_100k_min', 'q2-read.csv', {'offered': 100000}, None,
  ['dist_api_p99'], 'min', '{:.1f}')
D('rd.q2.dist_p99_100k_max', 'q2-read.csv', {'offered': 100000}, None,
  ['dist_api_p99'], 'max', '{:.1f}')

PCT('rd.fix.poll_gm_loss', P3,
    SEL({'cell': 'get_many-32, 64 B, c1', 'arm': 'live_poll_queues 4'}, cols=['rate_mean']),
    SEL({'cell': 'get_many-32, 64 B, c1', 'arm': 'interrupt'}, cols=['rate_mean']),
    '{:.0f}')
# Parallel-regime means over the three 1 KiB read c16/c64 repetitions.
for point in ('c16', 'c64'):
    wl = ['1 KiB read {}'.format(point)] + \
         ['1 KiB read {}-r{}'.format(point, r) for r in (2, 3)]
    for tag, col in (('dist', 'dist'), ('nat16', 'nat16'), ('nat48', 'nat48')):
        mean_d('par.mean_{}_read1k_{}'.format(tag, point), PC, wl, [col],
               '{:.0f}', group=True)
    for col, suffix in (('dist', 'dist'), ('n16', 'nat16'), ('n48', 'nat48')):
        mean_d('par.mean_{}_p99_read1k_{}'.format(suffix, point), PL1,
               ['read-{}'.format(point)] +
               ['read-{}-r{}'.format(point, r) for r in (2, 3)],
               ['{}_p99'.format(col)], '{:.0f}', group=True)
    mean_d('par.mean_dist_p50_read1k_{}'.format(point), PL1,
           ['read-{}'.format(point)] +
           ['read-{}-r{}'.format(point, r) for r in (2, 3)],
           ['dist_p50'], '{:.0f}', group=True)
PCT('rd.par.read1k_gain_mean', PC,
    SEL(None, {'workload': ['1 KiB read c16', '1 KiB read c16-r2',
                            '1 KiB read c16-r3']}, ['dist'], 'mean'),
    SEL(None, {'workload': ['1 KiB read c64', '1 KiB read c64-r2',
                            '1 KiB read c64-r3']}, ['dist'], 'mean'),
    '{:.1f}')
RATIO_OF('rd.par.dist_read1k_c64_vs_nat16', PC,
         SEL(None, {'workload': ['1 KiB read c64', '1 KiB read c64-r2',
                                 '1 KiB read c64-r3']}, ['nat16'], 'mean'),
         SEL(None, {'workload': ['1 KiB read c64', '1 KiB read c64-r2',
                                 '1 KiB read c64-r3']}, ['dist'], 'mean'),
         '{:.1f}')
clone('rd.par.dist_read1k_c16_k', 'par.mean_dist_read1k_c16', '{:.1f}', 1e-3)
clone('rd.par.dist_read1k_c64_k', 'par.mean_dist_read1k_c64', '{:.1f}', 1e-3)
clone('rd.par.dist_read1k_plateau_k', 'rd.par.dist_read1k_c16_k', '{:.0f}', None)
clone('rd.par.p50_read1k_c16', 'par.mean_dist_p50_read1k_c16', '{:.0f}', None)
clone('rd.par.p50_read1k_c64', 'par.mean_dist_p50_read1k_c64', '{:.0f}', None)

# ------------------------------------------------------------------ write numbers
lines = ['% Generated by make_tables.py from data/*.csv. Do not edit.']
for spec in SPECS:
    key = spec['key']
    text = show(spec)
    lines.append(r'\expandafter\gdef\csname n@\detokenize{' + key +
                 r'}\endcsname{' + text + '}')
for k, v in (('w.cells', '191'), ('w.dist_cells', '99'), ('w.nat_cells', '92')):
    lines.append(r'\expandafter\gdef\csname n@\detokenize{' + k + r'}\endcsname{' + v + '}')
(HERE / 'numbers.tex').write_text('\n'.join(lines) + '\n')
(HERE / 'numbers-spec.json').write_text(json.dumps(
    {'specs': SPECS}, indent=2) + '\n')

# Check every spec renders.
for spec in SPECS:
    show(spec)
print('wrote numbers.tex with %d macros' % len(SPECS))


# ================================================================== tables
def num(text, digits=1, group=False):
    if isinstance(text, str):
        text = text.strip()
        if text.endswith('x'):
            text = text[:-1]
        text = text.replace(',', '')
    val = float(text)
    return f'{val:,.{digits}f}' if group else f'{val:.{digits}f}'


def table(name, header, body, align=None):
    cols = align or 'l' + 'r' * (len(header) - 1)
    out = [r'\begin{tabular}{' + cols + '}', r'\toprule',
           ' & '.join(header) + r' \\', r'\midrule']
    for row in body:
        out.append(row if isinstance(row, str) else ' & '.join(row) + r' \\')
    out.extend([r'\bottomrule', r'\end{tabular}'])
    (HERE / name).write_text('\n'.join(out) + '\n')


# Table 1: experimental matrix.
table('tab-method.tex',
      [r'Set', r'Topology and platform', r'Dataset and memory cap',
       r'Workloads', r'Repetitions'],
      [[r'Fair matrix (F)',
        r'Native: one host. Dist.: coordinator + 1/2/5 owners. \texttt{z4m-highmem-16} (16 vCPU, local SSD), RDMA.',
        r'4.19\,M keys at 64\,B--1\,KiB; 524{,}288 keys at 8\,KiB; 16\,GiB per-role cgroup cap.',
        r'Q1 c1 service cost; Q2 open-loop 10k/50k/100k (60\,s); Q5 batches 32/256; Q6 replay; get\_many; pack; owner scaling.',
        r'One per cell; native Q1 three repetitions.'],
       [r'Mechanism study (M)',
        r'Coordinator + 1 or 5 owners; 16 callers in 8 shards; same hosts.',
        r'4.19\,M keys (1\,KiB) or 4\,GiB payload.',
        r'Polling; serial vs parallel publication; hand-off spin; Q2 400k/800k offered; Q5 c16; Q6 c1/c8 replay; kernel floors and trace.',
        r'Three per cell (one for 16-caller polling); kernel r1/r2.'],
       [r'Parallel regime (P)',
        r'Fleet of coordinator + 5 owners (6 $\times$ -16) vs native -16 and -48.',
        r'349.1\,GB at 1\,KiB (340.9\,M entries); 359.8\,GB at 64\,KiB (5.49\,M entries); 112\,GiB coordinator/-16, 80\,GiB/owner, 350\,GiB -48.',
        r'Closed-loop 60\,s load curves c1--c256 (read, overwrite, mix50); fill; reopen; Q6 depth 4/16 at c8/c64.',
        r'One per point; 1\,KiB read c16/c64 three.'],
       [r'Kernel floors and trace (K)',
        r'One \texttt{z4m-highmem-16} host; kernel NVMe-oF target page-cache hot.',
        r'4\,KiB fio job over four io queues; ftrace stage probes.',
        r'QD1--16 interrupt/polled; initiator and target intervals.',
        r'Three repetitions (r1/r2 used).'],
       [r'Cross-store cells (X)',
        r'3 Nov 2026 run: coordinator + five storage hosts, 4{,}096 keys, \texttt{z4m-highmem-16}. 10 Nov 2026: mixed fleets.',
        r'1\,KiB c16 and c1; 64\,KiB c16; 7 external stores.',
        r'Scalar read, put, 32-key batch; contract column gives each store contract.',
        r'One (3 Nov); medians of 2--6 runs (10 Nov).']],
      r'lL{1.45in}L{1.55in}L{1.55in}L{1.05in}')

# Table 2: mechanisms and packing.
mech_rows = [
    ('Polling', 'read 1 KiB c1', '30,544.0 [30,356.2--30,648.0]',
     '38,469.5 [37,914.9--38,773.5]', '+25.9', '29.4/35.1', '22.6/27.9', '3 reps'),
    (r'Polling', r'\texttt{get\_many}-32, 64 B, c1',
     '3,258.7 [3,233.2--3,300.3]', '3,107.5 [3,049.5--3,138.7]', '-4.6',
     '291.5/317.0', '302.8/354.2', '3 reps'),
    ('Polling', 'read 1 KiB c16', '260,025.3', '273,170.8', '+5.1',
     '52.9/106.0', '47.5/148.7', '1 rep'),
    ('Polling', 'put 1 KiB c16', '97,453.7', '102,872.2', '+5.6',
     '151.0/308.3', '143.2/342.1', '1 rep'),
    ('Parallel publication', 'put 1 KiB c36, 5 owners',
     '118,316.4 [111,947.2--122,330.3]', '188,100.0 [179,388.3--192,911.7]',
     '+59.0', '198.6/983.3', '169.4/476.0', '3 reps'),
    ('Parallel publication', r'put\_batch 32 c16, 1 owner',
     '9,335.4', '10,789.0', '+15.6', '1,456.1/3,436.3', '1,206.5/2,968.3',
     '1 rep'),
    ('Hand-off spin', 'put 1 KiB c16, 1 owner',
     '95,404.0 [94,653.4--96,468.9]', '95,893.8 [94,167.9--97,331.7]',
     '+0.5', '151.8/400.1', '151.2/401.2', '3 reps; spread 1.9--3.4\\%'),
]
body = [[r, c, a, b, d, e, f, g] for r, c, a, b, d, e, f, g in mech_rows]
table('tab-mech-a.tex',
      [r'Mechanism', r'Cell', r'Control', r'Arm', r'$\Delta$ rate \%',
       r'p50/p99 ctrl', r'p50/p99 arm', r'Notes'], body,
      r'lL{1.1in}rrrrrL{.75in}')

pack_rows = []
for label, cell, arm, wnd in (
        ('64 B, 1 owner, off', 'Q1 64 B', 'off', 'W1'),
        ('64 B, 1 owner, pack', 'Q1 64 B', 'pack', 'W1'),
        ('1 KiB, 1 owner, off', 'Q1 1 KiB', 'off', 'W1'),
        ('1 KiB, 1 owner, pack', 'Q1 1 KiB', 'pack', 'W1'),
        ('64 B, 5 owners, off', 'Q1 64 B', 'off', 'W3'),
        ('64 B, 5 owners, pack', 'Q1 64 B', 'pack', 'W3'),
        ('1 KiB, 5 owners, off', 'Q1 1 KiB', 'off', 'W3'),
        ('1 KiB, 5 owners, pack', 'Q1 1 KiB', 'pack', 'W3'),
        ('Q2 10k off', 'Q2 10k', 'off', 'W1'),
        ('Q2 10k pack', 'Q2 10k', 'pack', 'W1'),
        ('Q2 100k off', 'Q2 100k', 'off', 'W1'),
        ('Q2 100k pack', 'Q2 100k', 'pack', 'W1')):
    row = pp(cell, arm, wnd)
    ns = num(row['page_bytes_per_payload'], 2) if arm == 'pack' else '--'
    pack_rows.append([label, num(row['lease_amp'], 2), ns,
                      num(row['device_per_payload'], 2),
                      num(row['owner_peak_GiB'], 2),
                      num(row['ops_per_s'], 1, True),
                      num(row['api_p99_us'], 1),
                      num(row['rejected'], 0, True)])
table('tab-mech-b.tex',
      [r'Pair', r'Lease', r'Namespace', r'SSD', r'Owner peak GiB',
       r'Ops/s', r'API p99', r'Rejected'], pack_rows,
      'lrrrrrrr')

# Table 3: replay, computed from the extracted CSVs.
q6_rows = TABLES['q6.csv']
q6r = {r['cell']: r for r in TABLES['gcp-q6-3r.csv']}
par_r = TABLES['par-replay.csv']


def rng(rows, col, digits=1, group=True):
    vals = [float(r[col]) for r in rows]
    return num(min(vals), digits, group) + '--' + num(max(vals), digits, group)


def mech_row(label, callers, dist_cell, nat_cell):
    d, n = q6r[dist_cell], q6r[nat_cell]
    calls = lambda r: (num(r['calls_mean'], 1, True) + ' [' +
                       num(r['calls_min'], 1, True) + '--' +
                       num(r['calls_max'], 1, True) + ']')
    ratio = '%.2f' % (float(n['calls_mean']) / float(d['calls_mean']))
    return (label, '--', str(callers), calls(d), calls(n), ratio,
            num(d['get_p50'], 1, True) + ' / ' + num(n['get_p50'], 1, True),
            num(d['get_p99'], 1, True) + ' / ' + num(n['get_p99'], 1, True),
            num(d['commit_p50'], 1, True) + ' / ' + num(n['commit_p50'], 1, True))


def par_row(depth, callers):
    d = find_par('dist 1+5', depth, callers)
    n = find_par('native -16', depth, callers)
    ratio = '%.2f' % (float(n['calls_s']) / float(d['calls_s']))
    return (f'Parallel, depth {depth}', str(depth), str(callers),
            num(d['calls_s'], 0, True), num(n['calls_s'], 0, True), ratio,
            num(d['get_p50'], 1, True) + ' / ' + num(n['get_p50'], 1, True),
            num(d['get_p99'], 1, True) + ' / ' + num(n['get_p99'], 1, True),
            num(d['commit_p50'], 1, True) + ' / ' + num(n['commit_p50'], 1, True))


def find_par(backend, depth, callers):
    chosen = [r for r in par_r if r['backend'] == backend and
              str(r['depth']) == str(depth) and str(r['callers']) == str(callers)]
    assert len(chosen) == 1, (backend, depth, callers, len(chosen))
    return chosen[0]


rep_rows = [
    ('Fair matrix, serial', r'1--8', '1', rng(q6_rows, 'dist_ops'),
     rng(q6_rows, 'nat_ops'), rng(q6_rows, 'ratio', 2),
     rng(q6_rows, 'dist_get_p50') + ' / ' + rng(q6_rows, 'nat_get_p50'),
     rng(q6_rows, 'dist_get_p99') + ' / ' + rng(q6_rows, 'nat_get_p99'),
     rng(q6_rows, 'dist_commit_p50') + ' / ' + rng(q6_rows, 'nat_commit_p50')),
    mech_row('Mechanism, serial', 1, 'c1 distributed', 'c1 native'),
    mech_row('Mechanism, concurrent', 8, 'c8 distributed', 'c8 native'),
    par_row(4, 8), par_row(4, 64), par_row(16, 8), par_row(16, 64),
]
table('tab-replay.tex',
      [r'Study', r'Depth', r'Callers', r'Dist.\ calls/s', r'Native calls/s',
       r'Native/Dist.', r'get p50 D/N', r'get p99 D/N', r'commit p50 D/N'],
      rep_rows, r'lrrrrrrrr')

# Table 4: cross-store.
X_NAMES = {'valkey_rdma': 'Valkey RDMA', 'valkey_tcp': 'Valkey TCP',
           'garnet': 'Garnet', 'kvrocks': 'Kvrocks', 'cassandra': 'Cassandra',
           'tikv': 'TiKV', 'foundationdb': 'FoundationDB'}
x1 = {(r['store'], r['profile']): r for r in TABLES['cross-1kib.csv']}
xc1 = {(r['store'], r['operation']): r for r in TABLES['cross-c1.csv']}
xk64 = {r['store']: r for r in TABLES['cross-64k.csv']}
xd = {(r['cell'], r['mode']): r for r in TABLES['cross-diag1.csv']}
xn = {r['cell']: r for r in TABLES['cross-native.csv']}
q1l = TABLES['q1-latency.csv']
# Native 1 KiB c1 cells are the diag1 matching-cells rows (same campaign as
# the distributed row); c16 cells are the same table's c16 rows.
n_r1 = xn['read_c1']
n_p1 = xn['put_c1']


def pair(row, a='p50_us', b='p99_us'):
    return num(row[a], group=True) + '/' + num(row[b], group=True)


body = []
body.append([r'Distributed Tidehunter$^{\mathrm{a}}$',
             'Page-cache ack, RF1',
             pair(xd[('read_c1', 'interrupt')]),
             pair(xd[('put_c1', 'interrupt')]),
             pair(xd[('read_c16', 'interrupt')]),
             pair(xd[('put_c16', 'interrupt')]),
             pair(xd[('get_many_c16', 'interrupt')]), '--'])
body.append([r'Native Tidehunter$^{\mathrm{b}}$', 'Page-cache ack, RF1',
             pair(n_r1, 'native_p50', 'native_p99'),
             pair(n_p1, 'native_p50', 'native_p99'),
             pair(xn['read_c16'], 'native_p50', 'native_p99'),
             pair(xn['put_c16'], 'native_p50', 'native_p99'),
             pair(xn['get_many_c16'], 'native_p50', 'native_p99'), '--'])
for store in ('valkey_rdma', 'valkey_tcp', 'garnet', 'kvrocks', 'cassandra',
              'tikv', 'foundationdb'):
    body.append([X_NAMES[store], xc1[(store, 'read')]['contract'],
                 pair(xc1[(store, 'read')]), pair(xc1[(store, 'put')]),
                 pair(x1[(store, 'read')]), pair(x1[(store, 'put')]),
                 pair(x1[(store, 'get_many')]), num(xk64[store]['p50_us'], group=True)])
table('tab-stores.tex',
      [r'Store', r'Acknowledgement contract',
       r'\shortstack{1\,KiB c1\\read p50/p99}',
       r'\shortstack{1\,KiB c1\\put p50/p99}',
       r'\shortstack{1\,KiB c16\\read p50/p99}',
       r'\shortstack{1\,KiB c16\\put p50/p99}',
       r'\shortstack{1\,KiB c16\\\texttt{get\_many}-32\\p50/p99}',
       r'\shortstack{64\,KiB c16\\put p50}'],
      body, r'lL{1.25in}rrrrrr')

# ================================================================== results tables
QL = {(int(r['b']), r['workload']): r for r in TABLES['q1-latency.csv']}
QR = {(int(r['b']), r['workload']): r for r in TABLES['q1-rate.csv']}


def frange(vals, digits=1, group=False):
    lo, hi = min(vals), max(vals)
    a, b = num(lo, digits, group), num(hi, digits, group)
    return a if a == b else a + '--' + b


def q1_pair(row, prefix, reps=('o1', 'o2', 'o5')):
    p50 = frange([float(row['{}_{}_p50'.format(prefix, o)]) for o in reps], 1)
    p99 = frange([float(row['{}_{}_p99'.format(prefix, o)]) for o in reps], 1)
    return p50 + ' / ' + p99


q1_rows = []
for b, label in ((64, '64 B'), (512, '512 B'), (1024, '1 KiB'), (8192, '8 KiB')):
    row = QL[(b, 'read-uniform')]
    rate = QR[(b, 'read-uniform')]
    q1_rows.append(['Read ' + label, q1_pair(row, 'nat'),
                    q1_pair(row, 'dist', ('o1',)), q1_pair(row, 'dist', ('o5',)),
                    frange([float(rate['ratio_' + o]) for o in ('o1', 'o2', 'o5')], 2)])
q1_rows.append(r'\addlinespace')
for b, label in ((64, '64 B'), (512, '512 B'), (1024, '1 KiB'), (8192, '8 KiB')):
    row = QL[(b, 'put-new')]
    rate = QR[(b, 'put-new')]
    q1_rows.append(['Put ' + label, q1_pair(row, 'nat'),
                    q1_pair(row, 'dist', ('o1',)), q1_pair(row, 'dist', ('o5',)),
                    frange([float(rate['ratio_' + o]) for o in ('o1', 'o2', 'o5')], 2)])
q1_rows.append(r'\addlinespace')
row, rate = QL[(1024, 'get_many-32')], QR[(1024, 'get_many-32')]
q1_rows.append([r'\texttt{get\_many}-32, 1 KiB', q1_pair(row, 'nat'),
                q1_pair(row, 'dist', ('o1',)), q1_pair(row, 'dist', ('o5',)),
                frange([float(rate['ratio_' + o]) for o in ('o1', 'o2', 'o5')], 2)])
table('tab-q1.tex',
      [r'Shape', r'Native p50/p99', r'Dist.\ 1 owner p50/p99',
       r'Dist.\ 5 owners p50/p99', r'Rate ratio'], q1_rows, 'lrrrr')

# decomposition table
gap = {(r['op'], int(r['value_b']), int(r['owners'])): r
       for r in TABLES['gap-decomposition.csv']}
q1b_picks = [('Read 64 B, 1 owner', 'read-uniform', 64, 1),
             ('Read 64 B, 5 owners', 'read-uniform', 64, 5),
             ('Read 8 KiB, 5 owners', 'read-uniform', 8192, 5),
             ('Put 64 B, 1 owner', 'put-new', 64, 1),
             ('Put 64 B, 5 owners', 'put-new', 64, 5),
             (r'\texttt{get\_many}-32, 5 owners', 'get_many-32', 64, 5),
             ('Q6 get 1 KiB, 1 owner', 'q6-get', 1024, 1)]
q1b_rows = []
for label, op, b, own in q1b_picks:
    r = gap[(op, b, own)]
    q1b_rows.append([label, num(r['api_mean'], 2), num(r['cq_us'], 2),
                     num(r['engine_us'], 2), num(r['client_us'], 2)])
table('tab-q1b.tex',
      [r'Operation', r'API mean', r'Completion', r'Engine', r'Client'],
      q1b_rows, 'lrrrr')

# kernel floor and polled decomposition table
FL = {(r['pattern'], r['mode'], int(r['qd'])): r
      for r in TABLES['gcp-floors.csv']}
TR = {(r['mode'], r['rep']): r for r in TABLES['gcp-trace.csv']}
PD = {r['cell']: r for r in TABLES['gcp-poll-diag1.csv']}


def trace_rng(mode, col):
    return frange([float(TR[(mode, rep)][col]) for rep in ('r1', 'r2')], 2)


rdi, rdp = FL[('read', 'interrupt', 1)], FL[('read', 'polled', 1)]
wri, wrp = FL[('write', 'interrupt', 1)], FL[('write', 'polled', 1)]
r1i = PD['read 1 KiB c1']
p1i = PD['put 1 KiB c1']
floor_i = float(rdi['p50_r1'])
floor_p = [float(rdp['p50_r1']), float(rdp['p50_r2'])]
rd_i = float(r1i['int_p50'])
rd_p = float(r1i['poll_p50'])
pt_i = float(p1i['int_p50'])
pt_p = float(p1i['poll_p50'])
wr_floor_i = [float(wri[c]) for c in ('p50_r0', 'p50_r1', 'p50_r2')]
wr_floor_p = [float(wrp[c]) for c in ('p50_r1', 'p50_r2')]
q1c_rows = [
    ['Read QD1 kernel floor', num(floor_i, 2), frange(floor_p, 2)],
    ['Target stage (trace)', trace_rng('interrupt', 'target_mean'),
     trace_rng('polled', 'target_mean')],
    ['Initiator interval (trace)', trace_rng('interrupt', 'host_mean'),
     trace_rng('polled', 'host_mean')],
    ['Read 1 KiB c1 p50', num(rd_i, 2), num(rd_p, 2)],
    ['Engine above read floor', num(rd_i - floor_i, 2),
     frange([rd_p - v for v in floor_p], 2)],
]
q1c_rows.append(r'\addlinespace')
q1c_rows += [
    ['Write QD1 kernel floor', frange(wr_floor_i, 2), frange(wr_floor_p, 2)],
    ['Put 1 KiB c1 p50', num(pt_i, 2), num(pt_p, 2)],
    ['Engine above write floor', frange([pt_i - v for v in wr_floor_i], 2),
     frange([pt_p - v for v in wr_floor_p], 2)],
]
table('tab-q1c.tex', [r'Quantity ($\mu$s)', r'Interrupt', r'Polled'],
      q1c_rows, 'lrr')

# concurrency: 16 calls in flight
Q2R = {(r['cell'], int(r['offered'])): r for r in TABLES['gcp-q2-3r.csv']}
conc_a = []
for label, cell, off, nat_cell in (
        ('Read 1 KiB, 1 owner', 'read 1 KiB, 1 owner', 400000, 'read 1 KiB, native'),
        ('Read 1 KiB, 5 owners', 'read 1 KiB, 5 owners', 400000, 'read 1 KiB, native'),
        ('Read 1 KiB, 1 owner', 'read 1 KiB, 1 owner', 800000, 'read 1 KiB, native'),
        ('Read 1 KiB, 5 owners', 'read 1 KiB, 5 owners', 800000, 'read 1 KiB, native'),
        ('Put 64 B, 5 owners', 'put-new 64 B, 5 owners', 400000, 'put-new 64 B, native'),
        ('Put 64 B, 5 owners', 'put-new 64 B, 5 owners', 800000, 'put-new 64 B, native')):
    r, n = Q2R[(cell, off)], Q2R[(nat_cell, off)]
    m = num(r['realized_mean'], 1, True)
    rngv = num(r['realized_min'], 1, True) + '--' + num(r['realized_max'], 1, True)
    conc_a.append([label, str(off // 1000) + 'k',
                   m + ' [' + rngv + ']', num(n['realized_mean'], 1, True),
                   '%.2f' % (float(n['realized_mean']) / float(r['realized_mean']))])
table('tab-conc-a.tex',
      [r'Cell', r'Offered/s', r'Dist.\ realized [min--max]',
       r'Native realized', r'N/D'], conc_a, 'lrrrr')

# fair open-loop top rung
q2f = TABLES['q2-read.csv']
q2p = TABLES['q2-put.csv']
r100 = [r for r in q2f if int(r['offered']) == 100000]
conc_b = [['Read 100k',
           frange([float(r['native_ok']) for r in r100], 1, True),
           frange([float(r['native_rej']) for r in r100], 0, True),
           frange([float(r['native_api_p99']) for r in r100], 1),
           frange([float(r['dist_ok']) for r in r100], 1, True),
           frange([float(r['dist_rej']) for r in r100], 0, True),
           frange([float(r['dist_api_p99']) for r in r100], 1)]]
for off in (10000, 50000, 100000):
    r = [x for x in q2p if int(x['offered']) == off][0]
    conc_b.append(['Put ' + str(off // 1000) + 'k',
                   num(r['native_ok'], 1, True),
                   num(r['native_rej'], 0, True),
                   num(r['native_api_p99'], 1),
                   num(r['w1_ok'], 1, True),
                   num(r['w1_rej'], 0, True),
                   num(r['w1_api_p99'], 1)])
table('tab-conc-b.tex',
      [r'Cell', r'Native rate', r'Native rej.', r'Native p99',
       r'Dist.\ rate', r'Dist.\ rej.', r'Dist.\ p99'], conc_b,
      'lrrrrrr')

# batch throughput and owner scaling
conc_c = []
for r in TABLES['q5.csv']:
    conc_c.append(['Batch ' + r['batch'], r['c'],
                   num(r['native_batches_s'], 1, True),
                   num(r['w1_batches_s'], 1, True),
                   num(r['ratio'], 2),
                   num(r['native_api_p50'], 1),
                   num(r['w1_api_p50'], 1)])
table('tab-conc-c.tex',
      [r'Batch', r'c', r'Native batches/s', r'Dist.\ batches/s',
       r'N/D', r'Native p50', r'Dist.\ p50'], conc_c, 'lrrrrrr')

OWN = {(int(r['b']), r['workload']): r for r in TABLES['owner-q1.csv']}
om = {int(r['owners']): r for r in TABLES['owner-memory.csv']}
orow = OWN[(1024, 'read-uniform')]
oput = OWN[(1024, 'put-new')]
ogm = OWN[(1024, 'get_many-32')]
conc_d = [
    ['Read 1 KiB ops/s', num(orow['w1'], 1, True), num(orow['w2'], 1, True),
     num(orow['w3'], 1, True)],
    ['Read p50/p99', num(orow['w1_p50'], 1) + '/' + num(orow['w1_p99'], 1),
     num(orow['w2_p50'], 1) + '/' + num(orow['w2_p99'], 1),
     num(orow['w3_p50'], 1) + '/' + num(orow['w3_p99'], 1)],
    ['Put 1 KiB ops/s', num(oput['w1'], 1, True), num(oput['w2'], 1, True),
     num(oput['w3'], 1, True)],
    [r'\texttt{get\_many}-32 1 KiB calls/s', num(ogm['w1'], 1, True),
     num(ogm['w2'], 1, True), num(ogm['w3'], 1, True)],
    [r'\texttt{get\_many} p50/p99',
     num(ogm['w1_p50'], 1) + '/' + num(ogm['w1_p99'], 1),
     num(ogm['w2_p50'], 1) + '/' + num(ogm['w2_p99'], 1),
     num(ogm['w3_p50'], 1) + '/' + num(ogm['w3_p99'], 1)],
    ['Owner peak 64 B--1 KiB GiB', num(om[1]['peak_high_gib'], 2),
     num(om[2]['peak_high_gib'], 2),
     num(om[5]['peak_low_gib'], 2) + '--' + num(om[5]['peak_high_gib'], 2)],
    ['Owner peak 8 KiB GiB', num(om[1]['peak8_low_gib'], 2),
     num(om[2]['peak8_low_gib'], 2), num(om[5]['peak8_low_gib'], 2)],
    ['Device reads/read',
     frange([float(om[1]['dev_low']), float(om[1]['dev_high'])], 3),
     num(om[2]['dev_low'], 3), num(om[5]['dev_low'], 3)],
]
table('tab-conc-d.tex',
      [r'Metric (1 KiB, c1)', r'1 owner', r'2 owners', r'5 owners'],
      conc_d, 'lrrr')

# parallel load and tail table
PL1 = {(r['workload']): r for r in TABLES['par-lat-1k.csv']}
PL64 = {(r['workload']): r for r in TABLES['par-lat-64k.csv']}


def rep_vals(table, base, col):
    vals = [float(r[col]) for r in table
            if r['workload'] == base or r['workload'].startswith(base + '-r')]
    return sum(vals) / len(vals)


par_defs = [
    ('Read 1 KiB', 1, '1 KiB read c1', 'read-c1', False),
    ('Read 1 KiB', 4, '1 KiB read c4', 'read-c4', False),
    ('Read 1 KiB', 16, '1 KiB read c16', 'read-c16', False),
    ('Read 1 KiB', 64, '1 KiB read c64', 'read-c64', False),
    ('Read 1 KiB', 256, '1 KiB read c256', 'read-c256', False),
    ('Mix 1 KiB', 1, '1 KiB mix50 c1', 'mix50-c1', False),
    ('Mix 1 KiB', 16, '1 KiB mix50 c16', 'mix50-c16', False),
    ('Mix 1 KiB', 64, '1 KiB mix50 c64', 'mix50-c64', False),
    ('Overwrite 1 KiB', 1, '1 KiB write c1', 'write-c1', False),
    ('Overwrite 1 KiB', 16, '1 KiB write c16', 'write-c16', False),
    ('Overwrite 1 KiB', 64, '1 KiB write c64', 'write-c64', False),
    ('Read 64 KiB', 1, '64 KiB read c1', 'read-c1', False),
    ('Read 64 KiB', 16, '64 KiB read c16', 'read-c16', False),
    ('Read 64 KiB', 64, '64 KiB read c64', 'read-c64', False),
    ('Read 64 KiB', 256, '64 KiB read c256', 'read-c256', False),
    ('Mix 64 KiB', 1, '64 KiB mix50 c1', 'mix50-c1', False),
    ('Mix 64 KiB', 16, '64 KiB mix50 c16', 'mix50-c16', False),
    ('Overwrite 64 KiB', 1, '64 KiB write c1', 'write-c1', False),
    ('Overwrite 64 KiB', 64, '64 KiB write c64', 'write-c64', False),
]
par_rows = []
for label, c, base, latbase, repeated in par_defs:
    tabsrc = TABLES['par-load-64k.csv'] if '64 KiB' in base else TABLES['par-load-1k.csv']
    latsrc = TABLES['par-lat-64k.csv'] if '64 KiB' in base else TABLES['par-lat-1k.csv']
    d = rep_vals(tabsrc, latbase, 'dist')
    n16 = rep_vals(tabsrc, latbase, 'nat16')
    n48 = rep_vals(tabsrc, latbase, 'nat48')
    pd_ = rep_vals(latsrc, latbase, 'dist_p99')
    p16 = rep_vals(latsrc, latbase, 'n16_p99')
    p48 = rep_vals(latsrc, latbase, 'n48_p99')
    par_rows.append([label, str(c), num(d, 0, True), num(n16, 0, True),
                     num(n48, 0, True), num(pd_, 0, True),
                     num(p16, 0, True), num(p48, 0, True)])
table('tab-par.tex',
      [r'Workload', r'c', r'Dist.', r'-16', r'-48',
       r'Dist.\ p99', r'-16 p99', r'-48 p99'], par_rows, 'lrrrrrrr')

# fill, reopen, hit and footprint
FILLM = {(r['backend'], r['size']): r for r in TABLES['par-fill.csv']}
REOM = {(r['backend'], r['size']): r for r in TABLES['par-reopen.csv']}
HIT = {(r['case']): r for r in TABLES['par-hit.csv']}
par2_rows = []
for size in ('1 KiB', '64 KiB'):
    par2_rows.append(['Fill ' + size + ' (entries/s)'] + [
        num(FILLM[(be, size)]['fill_entries_s'], 0, True) for be in
        ('dist 1+5', 'native -16', 'native -48')])
for size in ('1 KiB', '64 KiB'):
    par2_rows.append(['Reopen ' + size + ' (mean s)'] + [
        num(REOM[(be, size)]['case_mean'], 2) for be in
        ('dist 1+5', 'native -16', 'native -48')])
h1k = {k: HIT['{}, 1 KiB: field'.format(k)] for k in ('dist 1+5', 'native -16', 'native -48')}
h64 = {k: HIT['{}, 64 KiB: field'.format(k)] for k in ('dist 1+5', 'native -16', 'native -48')}
par2_rows.append(['1 KiB read hit (c1--c256)',
                  num(h1k['dist 1+5']['read_c1'], 2),
                  num(h1k['native -16']['read_c1'], 2),
                  num(h1k['native -48']['read_c1'], 3) + '--' +
                  num(h1k['native -48']['read_c256'], 3)])
par2_rows.append(['64 KiB read hit (c64)', num(h64['dist 1+5']['read_c64'], 3),
                  num(h64['native -16']['read_c64'], 3),
                  num(h64['native -48']['read_c64'], 3)])
DEV = {r['case']: r for r in TABLES['par-hit-device.csv']}
par2_rows.append(['1 KiB read c64 device B/B',
                  num(DEV['dist 1+5, 1 KiB: device/requested']['read_c64'], 2),
                  num(DEV['native -16, 1 KiB: device/requested']['read_c64'], 2),
                  num(DEV['native -48, 1 KiB: device/requested']['read_c64'], 3)])
table('tab-par2.tex',
      [r'Quantity', r'Fleet (1+5)', r'Native -16', r'Native -48'],
      par2_rows, 'lrrr')

foot = TABLES['par-footprint.csv'][0]
dev1k = DEV['dist 1+5, 1 KiB: device/requested']
dev1k_lo = min(float(dev1k[k]) for k in ('read_c1', 'read_c16', 'read_c64'))
dev1k_hi = max(float(dev1k[k]) for k in ('read_c1', 'read_c16', 'read_c64'))
par3_rows = [
    ['Value payload (GB per owner)', num(foot['values_gb'], 1)],
    ['4 KiB-padded footprint (GB per owner)', num(foot['owner_total_gb'], 1)],
    ['Owner cache cap (GB equivalent of 80 GiB)', num(foot['owner_cap_gb'], 1)],
    ['Fits in owner cache', num(foot['fits_pct'], 0) + r'\%'],
    ['Uniform cap miss', num(foot['cap_miss'], 2)],
    ['Device miss (one 4 KiB read per miss)', num(foot['device_miss'], 2)],
    ['Device bytes per requested byte (c1--c64)', num(dev1k_lo, 2) + '--' + num(dev1k_hi, 2)],
    ['Device writes per payload byte', num(foot['write_ratio_lo'], 2) + '--' +
     num(foot['write_ratio_hi'], 2)],
    ['Padded space per value', num(foot['kib_per_value'], 1) + ' KiB'],
]
table('tab-par3.tex', [r'1 KiB c64 owner quantity', r'Value'], par3_rows,
      r'L{.55\linewidth}r')

# native 4 KiB pack-off rows (and extra 16 KiB rows)
PNR = TABLES['pack-native.csv']
packnat_rows = []
for size in (4096, 16384):
    if size == 16384:
        packnat_rows.append(r'\addlinespace')
    for r in [x for x in PNR if int(x['value_size']) == size]:
        plan = 'reviewed' if r['plan'] == 'reviewed' else 'extra'
        packnat_rows.append([
            str(size // 1024) + ' KiB', plan, r['workload'], r['callers'],
            num(r['ops_per_second'], 0, True), num(r['p50_us'], 0),
            num(r['p99_us'], 0), num(r['p999_us'], 0),
            num(r['reopen_s'], 1)])
table('tab-packnative.tex',
      [r'Value', r'Set', r'Workload', r'c', r'ops/s', r'p50', r'p99',
       r'p999', r'Reopen s'], packnat_rows, 'lllrrrrrr')

# Completed distributed 1 KiB pack rows.
PDR = TABLES['pack-dist.csv']
packdist_rows = []
for r in PDR:
    wl = r['workload'].replace('-cacheoff', ' (off)')
    cache = 'off' if int(r['coordinator_cache_bytes']) == 0 else '1 GiB'
    hit = num(r['owner_hit_ratio'], 2) if r['owner_hit_ratio'] else '--'
    packdist_rows.append([
        wl, r['callers'], num(r['ops_per_second'], 0, True),
        num(r['p50_us'], 0, True), num(r['p99_us'], 0, True),
        num(r['p999_us'], 0, True), hit, cache])
table('tab-packdist.tex',
      [r'Workload', r'c', r'ops/s', r'p50', r'p99', r'p99.9', r'Hit',
       r'Coord.\ cache'], packdist_rows, 'lrrrrrrl')

# Table 6: correctness findings.
corr = [
    [r'Short buffered write returns NVMe Internal/DNR mapped to EIO.',
     r'Resubmit one 4\,KiB page per command at the same offset from the same buffer; publish only after the last page.',
     r'Write cells complete under the live target; mid-rewrite crash leaves the frame unacknowledged, as any unacknowledged frame; write-retry counters separate from reads.'],
    [r'Packed page writes can overlap.',
     r'One open page, one writer, page-ordered: a new write starts above every in-flight write; distinct pages may overlap (bound 2).',
     r'Packed rows valid: overlap 0 at one caller and 3.86--4.56\% of frames in open loop; packing is defined only for the page-cache tier.'],
    [r'Unbounded replay memory.',
     r'Apply \texttt{max\_dirty\_keys} during replay, spill at the memory limit, never split a batch.',
     r'Replay peaks 6.55--6.61\,GiB in the fair and mechanism matrices; recovery is 2.2$\times$ slower at 100\,M entries (earlier case); no reported row changes.'],
    [r'Caller deadline vs slow owner.',
     r'Deadline = max(timeout, 2$\times$NVMe-oF I/O timeout + 1\,s).',
     r'A slow owner yields a slow write, not a failed case; reported p99 includes the slow-owner tail.'],
    [r'\texttt{leased\_seal\_samples} recorded twice per packed frame.',
     r'Exclude the derived values-per-frame column; compute frame and page counts from accepted puts and frame histograms.',
     r'No values-per-frame or frame\_members\_mean value is used; lease, namespace, SSD, peak and overlap counters are unaffected.'],
    [r'Replay gates and classification differ.',
     r'Fair rows \texttt{exploratory} (native 5\,s vs distributed 60\,s); mechanism/parallel replay requalified \texttt{completed}/\texttt{qualified} (10\,s/2\,s).',
     r'Throughput and service latency are comparable; elapsed time is not used.'],
]
table('tab-correctness.tex',
      [r'Finding', r'Mechanism or rule', r'Effect on interpretation'], corr,
      r'L{.20\linewidth}L{.31\linewidth}L{.37\linewidth}')

# Table 7: evidence hashes.
inputs = json.loads((HERE / 'inputs.json').read_text())
hash_rows = []
for name, meta in sorted(inputs['inputs'].items()):
    h = meta['sha256']
    chunks = [h[i:i + 16] for i in range(0, len(h), 16)]
    hash_rows.append([r'\path{' + name + r'}', r'\texttt{' + r'\allowbreak '.join(chunks) + '}'])
table('tab-hashes.tex', [r'Evidence file', r'SHA-256'], hash_rows,
      r'L{.34\linewidth}L{.60\linewidth}')

print('wrote tables')
