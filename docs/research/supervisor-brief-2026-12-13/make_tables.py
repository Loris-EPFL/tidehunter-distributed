#!/usr/bin/env python3
"""Generate numbers.tex, numbers-spec.json and the tab-*.tex files.

All measured values come from data/*.csv, extracted from the evidence reports by
build_fair_inputs.py. Each macro records its source file, row selector,
aggregation and format in numbers-spec.json; verify_brief.py recomputes it
without importing this module.
"""
import csv
import json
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


def show(spec):
    value = render(spec)
    if spec.get('raw'):
        return str(value)
    value = value * spec.get('scale', 1)
    text = spec.get('fmt', '{:.1f}').format(value)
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
RATIO_OF('par.pack_bound', PC,
    SEL({'workload': '64 KiB read c64'}, cols=['dist']),
    SEL({'workload': '1 KiB read c64'}, cols=['dist']), '{:.2f}')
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

# ------------------------------------------------------------------ pack rehearsal and fill
PRF = 'pack-rehearsal.csv'
PDFILL = 'pack-dist-fill.csv'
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
D('packrun.dist_writes', PDFILL, None, None, ['writes'], 'first', '{:.0f}', group=True)
D('packrun.dist_writes_m', PDFILL, None, None, ['writes'], 'first', '{:.1f}', scale=1e-6)
D('packrun.dist_elapsed_s', PDFILL, None, None, ['elapsed_s'], 'first', '{:.1f}', group=True)
D('packrun.dist_fill_rate', PDFILL, None, None, ['writes_per_s'], 'first', '{:.0f}', group=True)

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
