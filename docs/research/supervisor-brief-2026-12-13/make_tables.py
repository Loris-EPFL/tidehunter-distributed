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

# --------------------------------------------------- platform and packed-wide
for key, metric, fmt in (
        ('setup.vcpu', 'vcpu', '{:.0f}'),
        ('setup.ram_gib', 'ram_gib', '{:.1f}'),
        ('setup.fair_cap_gib', 'fair_cap_gib', '{:.0f}'),
        ('setup.placement', 'placement_max_distance', '{:.0f}'),
        ('setup.nat48_cap_gib', 'nat48_cap_gib', '{:.0f}'),
        ('setup.par_coord_gib', 'par_coord_cap_gib', '{:.0f}'),
        ('setup.par_owner_gib', 'par_owner_cap_gib', '{:.0f}'),
        ('setup.pack_coord_cache_gib', 'pack_coord_cache_gib', '{:.0f}'),
        ('setup.pack_coord_cap_gib', 'pack_coord_cap_gib', '{:.0f}'),
        ('setup.pack_owner_cap_gib', 'pack_owner_cap_gib', '{:.0f}'),
        ('setup.pack_native_cap_gib', 'pack_native_cap_gib', '{:.0f}')):
    D(key, 'platform.csv', {'metric': metric}, None, ['value'], 'first', fmt)
D('setup.pack_hosts', 'packed-wide.csv',
  {'backend': 'dist', 'value_size': 1024, 'workload': 'read-c16'},
  None, ['hosts'], 'first', '{:.0f}')
D('setup.native_hosts', 'packed-wide.csv',
  {'backend': 'native', 'value_size': 1024, 'workload': 'read-c16'},
  None, ['hosts'], 'first', '{:.0f}')
D('setup.pack_callers_max', 'packed-wide.csv', None, {'callers': [1, 4, 8, 16]},
  ['callers'], 'max', '{:.0f}')

for s, label in ((1024, '1k'), (4096, '4k'), (16384, '16k')):
    base = {'value_size': s, 'workload': 'read-c16'}
    D('pw.entries_' + label, 'packed-wide-pairs.csv', base, None,
      ['entries'], 'first', '{:.0f}', group=True)
    D('pw.dataset_' + label + '_gb', 'packed-wide-pairs.csv', base, None,
      ['dataset_gb'], 'first', '{:.1f}')
    D('pw.fill_' + label + '_k', 'packed-wide-pairs.csv', base, None,
      ['dist_fill_ops'], 'first', '{:.1f}', scale=1e-3)
    D('pw.fill_nat_' + label + '_k', 'packed-wide-pairs.csv', base, None,
      ['nat_fill_ops'], 'first', '{:.1f}', scale=1e-3)
    D('pw.reopen_dist_' + label, 'packed-wide-pairs.csv', base, None,
      ['dist_reopen_s'], 'first', '{:.2f}')
    D('pw.reopen_nat_' + label, 'packed-wide-pairs.csv', base, None,
      ['nat_reopen_s'], 'first', '{:.2f}')
    for c in (1, 4, 8, 16):
        wl = 'read-c%d' % c
        w = {'value_size': s, 'workload': wl}
        for col, tag, fmt, scale in (
                ('dist_ops_per_second', 'd', '{:.1f}', 1e-3),
                ('nat_ops_per_second', 'n', '{:.1f}', 1e-3),
                ('ratio', 'r', '{:.2f}', 1)):
            D('pw.read%s_c%d_%s' % (label, c, tag), 'packed-wide-pairs.csv',
              w, None, [col], 'first', fmt, scale=scale)
        for col, tag in (('dist_p50_us', 'p50_d'), ('nat_p50_us', 'p50_n'),
                         ('dist_p99_us', 'p99_d'), ('nat_p99_us', 'p99_n')):
            D('pw.read%s_c%d_%s' % (label, c, tag), 'packed-wide-pairs.csv',
              w, None, [col], 'first', '{:.0f}')
    for wl, wtag in (('mix50', 'mix'), ('write', 'write')):
        for c in (8, 16):
            w = {'value_size': s, 'workload': '%s-c%d' % (wl, c)}
            for col, tag, fmt, scale in (
                    ('dist_ops_per_second', 'd', '{:.1f}', 1e-3),
                    ('nat_ops_per_second', 'n', '{:.1f}', 1e-3),
                    ('ratio', 'r', '{:.2f}', 1),
                    ('dist_mean_us', 'mean_d', '{:.1f}', 1),
                    ('nat_mean_us', 'mean_n', '{:.1f}', 1)):
                D('pw.%s%s_c%d_%s' % (wtag, label, c, tag),
                  'packed-wide-pairs.csv', w, None, [col], 'first', fmt,
                  scale=scale)

D('pw.read_ratio_min', 'packed-wide-pairs.csv',
  None, {'workload': ['read-c1', 'read-c4', 'read-c8', 'read-c16']},
  ['ratio'], 'min', '{:.2f}')
D('pw.read_ratio_max', 'packed-wide-pairs.csv',
  None, {'workload': ['read-c1', 'read-c4', 'read-c8', 'read-c16']},
  ['ratio'], 'max', '{:.2f}')
D('pw.read_c16_ratio_min', 'packed-wide-pairs.csv',
  {'workload': 'read-c16'}, None, ['ratio'], 'min', '{:.2f}')
D('pw.read_c16_ratio_max', 'packed-wide-pairs.csv',
  {'workload': 'read-c16'}, None, ['ratio'], 'max', '{:.2f}')
D('pw.mix_ratio_min', 'packed-wide-pairs.csv',
  None, {'workload': ['mix50-c8', 'mix50-c16']}, ['ratio'], 'min', '{:.2f}')
D('pw.mix_ratio_max', 'packed-wide-pairs.csv',
  None, {'workload': ['mix50-c8', 'mix50-c16']}, ['ratio'], 'max', '{:.2f}')
D('pw.write_ratio_min', 'packed-wide-pairs.csv',
  None, {'workload': ['write-c8', 'write-c16']}, ['ratio'], 'min', '{:.2f}')
D('pw.write_ratio_max', 'packed-wide-pairs.csv',
  None, {'workload': ['write-c8', 'write-c16']}, ['ratio'], 'max', '{:.2f}')
D('pw.read_1k_c16_d', 'packed-wide-pairs.csv',
  {'value_size': 1024, 'workload': 'read-c16'}, None,
  ['dist_ops_per_second'], 'first', '{:.1f}', scale=1e-3)
D('pw.read_1k_c16_n', 'packed-wide-pairs.csv',
  {'value_size': 1024, 'workload': 'read-c16'}, None,
  ['nat_ops_per_second'], 'first', '{:.1f}', scale=1e-3)
D('pw.hit_min', 'packed-wide-pairs.csv',
  None, {'workload': ['read-c1', 'read-c4', 'read-c8', 'read-c16']},
  ['dist_hit'], 'min', '{:.3f}')
D('pw.hit_1k', 'packed-wide-pairs.csv',
  {'value_size': 1024, 'workload': 'read-c16'}, None,
  ['dist_hit'], 'first', '{:.3f}')
D('pw.footprint_1k', 'packed-wide-pairs.csv',
  {'value_size': 1024, 'workload': 'write-c16'}, None,
  ['dist_footprint_bpb'], 'first', '{:.2f}')
D('pw.footprint_4k', 'packed-wide-pairs.csv',
  {'value_size': 4096, 'workload': 'write-c16'}, None,
  ['dist_footprint_bpb'], 'first', '{:.2f}')
D('pw.footprint_16k', 'packed-wide-pairs.csv',
  {'value_size': 16384, 'workload': 'write-c16'}, None,
  ['dist_footprint_bpb'], 'first', '{:.2f}')
D('pw.residency_1k_owner', 'packed-wide-pairs.csv',
  {'value_size': 1024, 'workload': 'read-c16'}, None,
  ['dist_residency_gb'], 'first', '{:.1f}')
D('pw.residency_1k_total_gb', 'packed-wide.csv',
  {'backend': 'dist', 'value_size': 1024, 'workload': 'read-c16'}, None,
  ['owner_cache_residency_bytes'], 'first', '{:.1f}', scale=1e-9)
D('pw.unpacked_read1k_c16', 'par-load-1k.csv',
  None, {'workload': ['read-c16', 'read-c16-r2', 'read-c16-r3']},
  ['dist'], 'mean', '{:.1f}', scale=1e-3)
RATIO_OF('pw.read1k_c16_gain', 'packed-wide-pairs.csv',
         SEL({'value_size': 1024, 'workload': 'read-c16'},
             cols=['dist_ops_per_second']),
         SEL({'file': 'par-load-1k.csv'},
             {'workload': ['read-c16', 'read-c16-r2', 'read-c16-r3']},
             ['dist'], 'mean'),
         '{:.1f}')
RATIO_OF('pw.read1k_c1_vs_nat48', 'packed-wide-pairs.csv',
         SEL({'value_size': 1024, 'workload': 'read-c1'},
             cols=['dist_ops_per_second']),
         SEL({'file': 'par-load-1k.csv', 'workload': 'read-c1'},
             cols=['nat48']),
         '{:.2f}')
RATIO_OF('pw.read1k_c16_vs_nat48', 'packed-wide-pairs.csv',
         SEL({'value_size': 1024, 'workload': 'read-c16'},
             cols=['dist_ops_per_second']),
         SEL({'file': 'par-load-1k.csv', 'workload': 'read-c16'},
             cols=['nat48']),
         '{:.2f}')
D('pw.unpacked_read1k_c64', 'par-load-1k.csv',
  None, {'workload': ['read-c64', 'read-c64-r2', 'read-c64-r3']},
  ['dist'], 'mean', '{:.1f}', scale=1e-3)
D('pw.write16k_c16_d', 'packed-wide-pairs.csv',
  {'value_size': 16384, 'workload': 'write-c16'}, None,
  ['dist_ops_per_second'], 'first', '{:.1f}', scale=1e-3)
D('pw.write16k_c16_n', 'packed-wide-pairs.csv',
  {'value_size': 16384, 'workload': 'write-c16'}, None,
  ['nat_ops_per_second'], 'first', '{:.1f}', scale=1e-3)
D('pw.write16k_c8_d', 'packed-wide-pairs.csv',
  {'value_size': 16384, 'workload': 'write-c8'}, None,
  ['dist_ops_per_second'], 'first', '{:.1f}', scale=1e-3)
D('pw.write16k_c8_n', 'packed-wide-pairs.csv',
  {'value_size': 16384, 'workload': 'write-c8'}, None,
  ['nat_ops_per_second'], 'first', '{:.1f}', scale=1e-3)

for key, metric, fmt in (
        ('lw.max_inflight', 'max_inflight_requests', '{:.0f}'),
        ('lw.occupancy', 'measured_frame_occupancy', '{:.1f}'),
        ('lw.q5_callers', 'q5_b32_c16_callers', '{:.0f}'),
        ('lw.q5_batches', 'q5_b32_c16_batches_s', '{:.1f}'),
        ('lw.q5_api_mean', 'q5_b32_c16_api_mean_us', '{:.1f}'),
        ('lw.q5_frames_inflight', 'q5_b32_c16_frames_inflight', '{:.1f}')):
    D(key, 'lease-window.csv', {'metric': metric}, None, ['value'], 'first', fmt)
for cell, tag in (('distributed c1', 'c1_dist'), ('native c1', 'c1_nat'),
                  ('distributed c16', 'c16_dist'), ('native c16', 'c16_nat')):
    D('q5r.%s_batches' % tag, 'gcp-q5-3r.csv', {'cell': cell}, None,
      ['batches_mean'], 'first', '{:.0f}')
    D('q5r.%s_p50' % tag, 'gcp-q5-3r.csv', {'cell': cell}, None,
      ['p50'], 'first', '{:.0f}')
    D('q5r.%s_p99' % tag, 'gcp-q5-3r.csv', {'cell': cell}, None,
      ['p99'], 'first', '{:.0f}')
    D('q5r.%s_inflight' % tag, 'gcp-q5-3r.csv', {'cell': cell}, None,
      ['inflight'], 'first', '{:.2f}')
for cell, tag in (('c1 distributed', 'c1_dist'), ('c1 native', 'c1_nat'),
                  ('c8 distributed', 'c8_dist'), ('c8 native', 'c8_nat')):
    D('q6r.%s_get_p50' % tag, 'gcp-q6-3r.csv', {'cell': cell}, None,
      ['get_p50'], 'first', '{:.1f}')
    D('q6r.%s_get_p99' % tag, 'gcp-q6-3r.csv', {'cell': cell}, None,
      ['get_p99'], 'first', '{:.1f}')
    D('q6r.%s_commit_p50' % tag, 'gcp-q6-3r.csv', {'cell': cell}, None,
      ['commit_p50'], 'first', '{:.0f}')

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


