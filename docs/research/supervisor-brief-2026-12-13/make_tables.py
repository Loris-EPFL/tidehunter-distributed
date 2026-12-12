#!/usr/bin/env python3
"""Generate numbers.tex, numbers-spec.json and the tab-*.tex files.

All values come from data/*.csv, which build_fair_inputs.py extracts from
evidence/RESULTS.md (and the campaign B report). A macro is defined by a
selector, an aggregation and a format; numbers-spec.json records it so that
verify_brief.py can recompute every value without importing this module.
"""
import csv
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
DATA = HERE / 'data'


def rows(name):
    with (DATA / name).open(newline='') as handle:
        return list(csv.DictReader(handle))


def pick(table, where):
    out = []
    for row in table:
        if all(str(row[k]) == str(v) for k, v in where.items()):
            out.append(row)
    return out


def value(table, spec):
    chosen = pick(table, spec.get('where', {}))
    for key, allowed in spec.get('where_in', {}).items():
        chosen = [r for r in chosen if r[key] in [str(a) for a in allowed]]
    if not chosen:
        raise SystemExit(f'no row for {spec}')
    if spec.get('raw'):
        return chosen[0][spec['cols'][0]]
    cells = []
    for row in chosen:
        for col in spec['cols']:
            text = row[col]
            cells.append(float(text))
    agg = spec.get('agg', 'first')
    if agg == 'first':
        return cells[0]
    if agg == 'min':
        return min(cells)
    if agg == 'max':
        return max(cells)
    if agg == 'sum':
        return sum(cells)
    raise SystemExit(f'bad aggregation {agg}')


def fmt(spec, number):
    if spec.get('raw'):
        return str(number)
    scale = spec.get('scale', 1)
    value_ = number * scale
    text = spec.get('fmt', '{:.1f}').format(value_)
    if spec.get('group'):
        head, sep, tail = text.partition('.')
        head = '{:,}'.format(int(head))
        text = head + sep + tail
    return text


def macro_name(key):
    return key.replace('.', '@').replace('-', '@')


def define(key, text):
    return (r'\expandafter\gdef\csname n@\detokenize{' + key + r'}\endcsname{' +
            text + '}')


TABLES = {name: rows(name) for name in (
    'q1-rate.csv', 'q1-latency.csv', 'q2-read.csv', 'q2-put.csv', 'q5.csv',
    'q6.csv', 'pack.csv', 'owner-q1.csv', 'owner-memory.csv', 'preload.csv',
    'windows.csv', 'campaignb-results.csv', 'campaignb-kv.csv',
    'campaignb-memory.csv', 'owner-pack.csv', 'pack-pairs.csv',
    'gap-decomposition.csv', 'floors.csv')}

READ_B = [64, 512, 1024]
ALL_B = [64, 512, 1024, 8192]

SPECS = [
    {'key': 'q1.read_ratio_min', 'file': 'q1-rate.csv',
     'where': {'workload': 'read-uniform'}, 'where_in': {'b': READ_B},
     'cols': ['ratio_o1', 'ratio_o2', 'ratio_o5'], 'agg': 'min', 'fmt': '{:.2f}'},
    {'key': 'q1.read_ratio_max', 'file': 'q1-rate.csv',
     'where': {'workload': 'read-uniform'}, 'where_in': {'b': READ_B},
     'cols': ['ratio_o1', 'ratio_o2', 'ratio_o5'], 'agg': 'max', 'fmt': '{:.2f}'},
    {'key': 'q1.read8_ratio_min', 'file': 'q1-rate.csv',
     'where': {'workload': 'read-uniform', 'b': 8192},
     'cols': ['ratio_o1', 'ratio_o2', 'ratio_o5'], 'agg': 'min', 'fmt': '{:.2f}'},
    {'key': 'q1.read8_ratio_max', 'file': 'q1-rate.csv',
     'where': {'workload': 'read-uniform', 'b': 8192},
     'cols': ['ratio_o1', 'ratio_o2', 'ratio_o5'], 'agg': 'max', 'fmt': '{:.2f}'},
    {'key': 'q1.nat_read_p50_min', 'file': 'q1-latency.csv',
     'where': {'workload': 'read-uniform'}, 'where_in': {'b': READ_B},
     'cols': ['nat_o1_p50', 'nat_o2_p50', 'nat_o5_p50'], 'agg': 'min', 'fmt': '{:.1f}'},
    {'key': 'q1.nat_read_p50_max', 'file': 'q1-latency.csv',
     'where': {'workload': 'read-uniform'}, 'where_in': {'b': READ_B},
     'cols': ['nat_o1_p50', 'nat_o2_p50', 'nat_o5_p50'], 'agg': 'max', 'fmt': '{:.1f}'},
    {'key': 'q1.dist_read_p50_min', 'file': 'q1-latency.csv',
     'where_in': {'workload': ['read-uniform', 'read-zipf'], 'b': READ_B},
     'cols': ['dist_o1_p50', 'dist_o2_p50', 'dist_o5_p50'], 'agg': 'min', 'fmt': '{:.1f}'},
    {'key': 'q1.dist_read_p50_max', 'file': 'q1-latency.csv',
     'where_in': {'workload': ['read-uniform', 'read-zipf'], 'b': READ_B},
     'cols': ['dist_o1_p50', 'dist_o2_p50', 'dist_o5_p50'], 'agg': 'max', 'fmt': '{:.1f}'},
    {'key': 'q1.nat_read_p99_max', 'file': 'q1-latency.csv',
     'where_in': {'workload': ['read-uniform', 'read-zipf']},
     'cols': ['nat_o1_p99', 'nat_o2_p99', 'nat_o5_p99'], 'agg': 'max', 'fmt': '{:.1f}'},
    {'key': 'q1.dist_read_p99_min', 'file': 'q1-latency.csv',
     'where_in': {'workload': ['read-uniform', 'read-zipf'], 'b': READ_B},
     'cols': ['dist_o1_p99', 'dist_o2_p99', 'dist_o5_p99'], 'agg': 'min', 'fmt': '{:.1f}'},
    {'key': 'q1.dist_read_p99_max', 'file': 'q1-latency.csv',
     'where_in': {'workload': ['read-uniform', 'read-zipf'], 'b': READ_B},
     'cols': ['dist_o1_p99', 'dist_o2_p99', 'dist_o5_p99'], 'agg': 'max', 'fmt': '{:.1f}'},
    {'key': 'q1.put_ratio_min', 'file': 'q1-rate.csv', 'where': {'workload': 'put-new'},
     'cols': ['ratio_o1', 'ratio_o2', 'ratio_o5'], 'agg': 'min', 'fmt': '{:.2f}'},
    {'key': 'q1.put_ratio_max', 'file': 'q1-rate.csv', 'where': {'workload': 'put-new'},
     'cols': ['ratio_o1', 'ratio_o2', 'ratio_o5'], 'agg': 'max', 'fmt': '{:.2f}'},
    {'key': 'q1.nat_put_p50_max', 'file': 'q1-latency.csv', 'where': {'workload': 'put-new'},
     'where_in': {'b': READ_B},
     'cols': ['nat_o1_p50', 'nat_o2_p50', 'nat_o5_p50'], 'agg': 'max', 'fmt': '{:.1f}'},
    {'key': 'q1.dist_put_p50_min', 'file': 'q1-latency.csv', 'where': {'workload': 'put-new'},
     'where_in': {'b': READ_B},
     'cols': ['dist_o1_p50', 'dist_o2_p50', 'dist_o5_p50'], 'agg': 'min', 'fmt': '{:.1f}'},
    {'key': 'q1.dist_put_p50_max', 'file': 'q1-latency.csv', 'where': {'workload': 'put-new'},
     'where_in': {'b': READ_B},
     'cols': ['dist_o1_p50', 'dist_o2_p50', 'dist_o5_p50'], 'agg': 'max', 'fmt': '{:.1f}'},
    {'key': 'q1.getmany_ratio_min', 'file': 'q1-rate.csv', 'where': {'workload': 'get_many-32'},
     'cols': ['ratio_o1', 'ratio_o2', 'ratio_o5'], 'agg': 'min', 'fmt': '{:.2f}'},
    {'key': 'q1.getmany_ratio_max', 'file': 'q1-rate.csv', 'where': {'workload': 'get_many-32'},
     'cols': ['ratio_o1', 'ratio_o2', 'ratio_o5'], 'agg': 'max', 'fmt': '{:.2f}'},
    {'key': 'q1.nat_getmany_p50_min', 'file': 'q1-latency.csv', 'where': {'workload': 'get_many-32'},
     'cols': ['nat_o1_p50', 'nat_o2_p50', 'nat_o5_p50'], 'agg': 'min', 'fmt': '{:.1f}'},
    {'key': 'q1.nat_getmany_p50_max', 'file': 'q1-latency.csv', 'where': {'workload': 'get_many-32'},
     'cols': ['nat_o1_p50', 'nat_o2_p50', 'nat_o5_p50'], 'agg': 'max', 'fmt': '{:.1f}'},
    {'key': 'q1.dist_getmany_p50_min', 'file': 'q1-latency.csv', 'where': {'workload': 'get_many-32'},
     'cols': ['dist_o1_p50', 'dist_o2_p50', 'dist_o5_p50'], 'agg': 'min', 'fmt': '{:.1f}'},
    {'key': 'q1.dist_getmany_p50_max', 'file': 'q1-latency.csv', 'where': {'workload': 'get_many-32'},
     'cols': ['dist_o1_p50', 'dist_o2_p50', 'dist_o5_p50'], 'agg': 'max', 'fmt': '{:.1f}'},
    # Q2.
    {'key': 'q2.nat_rate_100k', 'file': 'q2-read.csv', 'where': {'offered': 100000},
     'cols': ['native_ok'], 'agg': 'min', 'fmt': '{:.1f}', 'group': True},
    {'key': 'q2.dist_rate_100k_min', 'file': 'q2-read.csv', 'where': {'offered': 100000},
     'cols': ['dist_ok'], 'agg': 'min', 'fmt': '{:.1f}', 'group': True},
    {'key': 'q2.dist_rate_100k_max', 'file': 'q2-read.csv', 'where': {'offered': 100000},
     'cols': ['dist_ok'], 'agg': 'max', 'fmt': '{:.1f}', 'group': True},
    {'key': 'q2.nat_p99_max', 'file': 'q2-read.csv', 'where': {},
     'cols': ['native_api_p99'], 'agg': 'max', 'fmt': '{:.1f}'},
    {'key': 'q2.dist_p99_min', 'file': 'q2-read.csv', 'where': {},
     'cols': ['dist_api_p99'], 'agg': 'min', 'fmt': '{:.1f}'},
    {'key': 'q2.dist_p99_max', 'file': 'q2-read.csv', 'where': {},
     'cols': ['dist_api_p99'], 'agg': 'max', 'fmt': '{:.1f}'},
    {'key': 'q2.dist_rej_min', 'file': 'q2-read.csv', 'where': {'offered': 100000},
     'cols': ['dist_rej'], 'agg': 'min', 'fmt': '{:.0f}', 'group': True},
    {'key': 'q2.dist_rej_max', 'file': 'q2-read.csv', 'where': {'offered': 100000},
     'cols': ['dist_rej'], 'agg': 'max', 'fmt': '{:.0f}', 'group': True},
    {'key': 'q2.nat_put_10k', 'file': 'q2-put.csv', 'where': {'offered': 10000},
     'cols': ['native_ok'], 'agg': 'first', 'fmt': '{:.1f}', 'group': True},
    {'key': 'q2.w1_put_rej_10k', 'file': 'q2-put.csv', 'where': {'offered': 10000},
     'cols': ['w1_rej'], 'agg': 'first', 'fmt': '{:.0f}'},
    {'key': 'q2.nat_put_p99_min', 'file': 'q2-put.csv', 'where': {},
     'cols': ['native_api_p99'], 'agg': 'min', 'fmt': '{:.1f}'},
    {'key': 'q2.nat_put_p99_max', 'file': 'q2-put.csv', 'where': {},
     'cols': ['native_api_p99'], 'agg': 'max', 'fmt': '{:.1f}'},
    {'key': 'q2.w1_put_p99_min', 'file': 'q2-put.csv', 'where': {},
     'cols': ['w1_api_p99'], 'agg': 'min', 'fmt': '{:.1f}'},
    {'key': 'q2.w1_put_p99_max', 'file': 'q2-put.csv', 'where': {},
     'cols': ['w1_api_p99'], 'agg': 'max', 'fmt': '{:.1f}'},
    {'key': 'q2.nat_put_rej_100k', 'file': 'q2-put.csv', 'where': {'offered': 100000},
     'cols': ['native_rej'], 'agg': 'first', 'fmt': '{:.0f}', 'group': True},
    {'key': 'q2.w1_put_rej_100k', 'file': 'q2-put.csv', 'where': {'offered': 100000},
     'cols': ['w1_rej'], 'agg': 'first', 'fmt': '{:.0f}', 'group': True},
    {'key': 'q2.nat_put_rej_50k', 'file': 'q2-put.csv', 'where': {'offered': 50000},
     'cols': ['native_rej'], 'agg': 'first', 'fmt': '{:.0f}', 'group': True},
    {'key': 'q2.w1_put_rej_50k', 'file': 'q2-put.csv', 'where': {'offered': 50000},
     'cols': ['w1_rej'], 'agg': 'first', 'fmt': '{:.0f}', 'group': True},
    # Q5.
    {'key': 'q5.ratio_min', 'file': 'q5.csv', 'where': {}, 'cols': ['ratio'], 'agg': 'min', 'fmt': '{:.2f}'},
    {'key': 'q5.ratio_max', 'file': 'q5.csv', 'where': {}, 'cols': ['ratio'], 'agg': 'max', 'fmt': '{:.2f}'},
    {'key': 'q5.nat_b32_c16', 'file': 'q5.csv', 'where': {'batch': 32, 'c': 16},
     'cols': ['native_batches_s'], 'agg': 'first', 'fmt': '{:.1f}', 'group': True},
    {'key': 'q5.w1_b32_c16', 'file': 'q5.csv', 'where': {'batch': 32, 'c': 16},
     'cols': ['w1_batches_s'], 'agg': 'first', 'fmt': '{:.1f}', 'group': True},
    # Q6.
    {'key': 'q6.ratio_min', 'file': 'q6.csv', 'where': {}, 'cols': ['ratio'], 'agg': 'min', 'fmt': '{:.2f}'},
    {'key': 'q6.ratio_max', 'file': 'q6.csv', 'where': {}, 'cols': ['ratio'], 'agg': 'max', 'fmt': '{:.2f}'},
    {'key': 'q6.nat_ops_max', 'file': 'q6.csv', 'where': {}, 'cols': ['nat_ops'], 'agg': 'max',
     'fmt': '{:.1f}', 'group': True},
    {'key': 'q6.dist_ops_min', 'file': 'q6.csv', 'where': {}, 'cols': ['dist_ops'], 'agg': 'min',
     'fmt': '{:.1f}', 'group': True},
    {'key': 'q6.nat_commit_max', 'file': 'q6.csv', 'where': {}, 'cols': ['nat_commits'], 'agg': 'max', 'fmt': '{:.1f}'},
    {'key': 'q6.dist_commit_min', 'file': 'q6.csv', 'where': {}, 'cols': ['dist_commits'], 'agg': 'min', 'fmt': '{:.1f}'},
    {'key': 'q6.dist_commit_max', 'file': 'q6.csv', 'where': {}, 'cols': ['dist_commits'], 'agg': 'max', 'fmt': '{:.1f}'},
    {'key': 'q6.nat_get_p50_max', 'file': 'q6.csv', 'where': {}, 'cols': ['nat_get_p50'], 'agg': 'max', 'fmt': '{:.1f}'},
    {'key': 'q6.dist_get_p50_min', 'file': 'q6.csv', 'where': {}, 'cols': ['dist_get_p50'], 'agg': 'min', 'fmt': '{:.1f}'},
    {'key': 'q6.dist_get_p50_max', 'file': 'q6.csv', 'where': {}, 'cols': ['dist_get_p50'], 'agg': 'max', 'fmt': '{:.1f}'},
    {'key': 'q6.nat_resp_p99_max', 'file': 'q6.csv', 'where': {}, 'cols': ['nat_get_resp_p99'], 'agg': 'max',
     'fmt': '{:.1f}', 'scale': 0.001},
    {'key': 'q6.dist_resp_p99_min', 'file': 'q6.csv', 'where': {}, 'cols': ['dist_get_resp_p99'], 'agg': 'min',
     'fmt': '{:.2f}', 'scale': 0.001},
    {'key': 'q6.dist_resp_p99_max', 'file': 'q6.csv', 'where': {}, 'cols': ['dist_get_resp_p99'], 'agg': 'max',
     'fmt': '{:.2f}', 'scale': 0.001},
    # Pack: pair matrix from PACK.md (evidence/pack-pairs.csv).
    {'key': 'pack.lease_off_64', 'file': 'pack-pairs.csv', 'where': {'window': 'W1', 'cell': 'Q1 64 B', 'arm': 'off'},
     'cols': ['lease_amp'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'pack.lease_on_64', 'file': 'pack-pairs.csv', 'where': {'window': 'W1', 'cell': 'Q1 64 B', 'arm': 'pack'},
     'cols': ['lease_amp'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'pack.ssd_off_64', 'file': 'pack-pairs.csv', 'where': {'window': 'W1', 'cell': 'Q1 64 B', 'arm': 'off'},
     'cols': ['device_per_payload'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'pack.ssd_on_64', 'file': 'pack-pairs.csv', 'where': {'window': 'W1', 'cell': 'Q1 64 B', 'arm': 'pack'},
     'cols': ['device_per_payload'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'pack.ns_on_64', 'file': 'pack-pairs.csv', 'where': {'window': 'W1', 'cell': 'Q1 64 B', 'arm': 'pack'},
     'cols': ['page_bytes_per_payload'], 'agg': 'first', 'fmt': '{:.1f}'},
    {'key': 'pack.lease_off_1k', 'file': 'pack-pairs.csv', 'where': {'window': 'W1', 'cell': 'Q1 1 KiB', 'arm': 'off'},
     'cols': ['lease_amp'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'pack.lease_on_1k', 'file': 'pack-pairs.csv', 'where': {'window': 'W1', 'cell': 'Q1 1 KiB', 'arm': 'pack'},
     'cols': ['lease_amp'], 'agg': 'first', 'fmt': '{:.3f}'},
    {'key': 'pack.ssd_off_1k', 'file': 'pack-pairs.csv', 'where': {'window': 'W1', 'cell': 'Q1 1 KiB', 'arm': 'off'},
     'cols': ['device_per_payload'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'pack.ssd_on_1k', 'file': 'pack-pairs.csv', 'where': {'window': 'W1', 'cell': 'Q1 1 KiB', 'arm': 'pack'},
     'cols': ['device_per_payload'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'pack.ns_on_1k', 'file': 'pack-pairs.csv', 'where': {'window': 'W1', 'cell': 'Q1 1 KiB', 'arm': 'pack'},
     'cols': ['page_bytes_per_payload'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'pack.peak_off_64', 'file': 'pack-pairs.csv', 'where': {'window': 'W1', 'cell': 'Q1 64 B', 'arm': 'off'},
     'cols': ['owner_peak_GiB'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'pack.peak_on_64', 'file': 'pack-pairs.csv', 'where': {'window': 'W1', 'cell': 'Q1 64 B', 'arm': 'pack'},
     'cols': ['owner_peak_GiB'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'pack.peak_on_1k', 'file': 'pack-pairs.csv', 'where': {'window': 'W1', 'cell': 'Q1 1 KiB', 'arm': 'pack'},
     'cols': ['owner_peak_GiB'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'pack.ops_off_1k', 'file': 'pack-pairs.csv', 'where': {'window': 'W1', 'cell': 'Q1 1 KiB', 'arm': 'off'},
     'cols': ['ops_per_s'], 'agg': 'first', 'fmt': '{:.1f}', 'group': True},
    {'key': 'pack.ops_on_1k', 'file': 'pack-pairs.csv', 'where': {'window': 'W1', 'cell': 'Q1 1 KiB', 'arm': 'pack'},
     'cols': ['ops_per_s'], 'agg': 'first', 'fmt': '{:.1f}', 'group': True},
    {'key': 'pack.pad_off_64', 'file': 'pack-pairs.csv', 'where': {'window': 'W1', 'cell': 'Q1 64 B', 'arm': 'off'},
     'cols': ['padding_pct'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'pack.pad_off_1k', 'file': 'pack-pairs.csv', 'where': {'window': 'W1', 'cell': 'Q1 1 KiB', 'arm': 'off'},
     'cols': ['padding_pct'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'pack.rej_off_10k', 'file': 'pack-pairs.csv', 'where': {'window': 'W1', 'cell': 'Q2 10k', 'arm': 'off'},
     'cols': ['rejected'], 'agg': 'first', 'fmt': '{:.0f}'},
    {'key': 'pack.rej_on_10k', 'file': 'pack-pairs.csv', 'where': {'window': 'W1', 'cell': 'Q2 10k', 'arm': 'pack'},
     'cols': ['rejected'], 'agg': 'first', 'fmt': '{:.0f}'},
    {'key': 'pack.ovl_10k', 'file': 'pack-pairs.csv', 'where': {'window': 'W1', 'cell': 'Q2 10k', 'arm': 'pack'},
     'cols': ['overlap_pct'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'pack.ops_off_100k', 'file': 'pack-pairs.csv', 'where': {'window': 'W1', 'cell': 'Q2 100k', 'arm': 'off'},
     'cols': ['ops_per_s'], 'agg': 'first', 'fmt': '{:.1f}', 'group': True},
    {'key': 'pack.ops_on_100k', 'file': 'pack-pairs.csv', 'where': {'window': 'W1', 'cell': 'Q2 100k', 'arm': 'pack'},
     'cols': ['ops_per_s'], 'agg': 'first', 'fmt': '{:.1f}', 'group': True},
    {'key': 'pack.rej_off_100k', 'file': 'pack-pairs.csv', 'where': {'window': 'W1', 'cell': 'Q2 100k', 'arm': 'off'},
     'cols': ['rejected'], 'agg': 'first', 'fmt': '{:.0f}', 'group': True},
    {'key': 'pack.rej_on_100k', 'file': 'pack-pairs.csv', 'where': {'window': 'W1', 'cell': 'Q2 100k', 'arm': 'pack'},
     'cols': ['rejected'], 'agg': 'first', 'fmt': '{:.0f}', 'group': True},
    # Owners and memory.
    {'key': 'own.read_w2_min', 'file': 'owner-q1.csv', 'where': {'workload': 'read-uniform'},
     'where_in': {'b': READ_B}, 'cols': ['w2_w1'], 'agg': 'min', 'fmt': '{:.2f}'},
    {'key': 'own.read_w2_max', 'file': 'owner-q1.csv', 'where': {'workload': 'read-uniform'},
     'where_in': {'b': READ_B}, 'cols': ['w2_w1'], 'agg': 'max', 'fmt': '{:.2f}'},
    {'key': 'own.put_w2_min', 'file': 'owner-q1.csv', 'where': {'workload': 'put-new'},
     'where_in': {'b': READ_B}, 'cols': ['w2_w1'], 'agg': 'min', 'fmt': '{:.2f}'},
    {'key': 'own.put_w2_max', 'file': 'owner-q1.csv', 'where': {'workload': 'put-new'},
     'where_in': {'b': READ_B}, 'cols': ['w2_w1'], 'agg': 'max', 'fmt': '{:.2f}'},
    {'key': 'own.put_w3_min', 'file': 'owner-q1.csv', 'where': {'workload': 'put-new'},
     'where_in': {'b': READ_B}, 'cols': ['w3_w1'], 'agg': 'min', 'fmt': '{:.2f}'},
    {'key': 'own.put_w3_max', 'file': 'owner-q1.csv', 'where': {'workload': 'put-new'},
     'where_in': {'b': READ_B}, 'cols': ['w3_w1'], 'agg': 'max', 'fmt': '{:.2f}'},
    {'key': 'own.getmany_w3_min', 'file': 'owner-q1.csv', 'where': {'workload': 'get_many-32'},
     'cols': ['w3_w1'], 'agg': 'min', 'fmt': '{:.2f}'},
    {'key': 'own.getmany_w3_max', 'file': 'owner-q1.csv', 'where': {'workload': 'get_many-32'},
     'cols': ['w3_w1'], 'agg': 'max', 'fmt': '{:.2f}'},
    {'key': 'own.put_w3_min', 'file': 'owner-q1.csv', 'where': {'workload': 'put-new'},
     'where_in': {'b': READ_B}, 'cols': ['w3_w1'], 'agg': 'min', 'fmt': '{:.2f}'},
    {'key': 'own.put_w3_max', 'file': 'owner-q1.csv', 'where': {'workload': 'put-new'},
     'where_in': {'b': READ_B}, 'cols': ['w3_w1'], 'agg': 'max', 'fmt': '{:.2f}'},
    {'key': 'own.peak_w1', 'file': 'owner-memory.csv', 'where': {'owners': 1},
     'cols': ['peak_high_gib'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'own.peak_w2', 'file': 'owner-memory.csv', 'where': {'owners': 2},
     'cols': ['peak_high_gib'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'own.peak_w3_low', 'file': 'owner-memory.csv', 'where': {'owners': 5},
     'cols': ['peak_low_gib'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'own.peak_w3_high', 'file': 'owner-memory.csv', 'where': {'owners': 5},
     'cols': ['peak_high_gib'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'own.dev_w1_max', 'file': 'owner-memory.csv', 'where': {'owners': 1},
     'cols': ['dev_high'], 'agg': 'first', 'fmt': '{:.3f}'},
    {'key': 'own.peak8_w1', 'file': 'owner-memory.csv', 'where': {'owners': 1},
     'cols': ['peak8_high_gib'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'own.peak8_w2', 'file': 'owner-memory.csv', 'where': {'owners': 2},
     'cols': ['peak8_high_gib'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'own.peak8_w3', 'file': 'owner-memory.csv', 'where': {'owners': 5},
     'cols': ['peak8_low_gib'], 'agg': 'first', 'fmt': '{:.2f}'},
    # Preload layout.
    {'key': 'pre.keys', 'file': 'preload.csv', 'where': {'window': 'W1', 'value_b': 64},
     'cols': ['keys'], 'agg': 'first', 'fmt': '{:.0f}', 'group': True},
    {'key': 'pre.lease', 'file': 'preload.csv', 'where': {'window': 'W1', 'value_b': 64},
     'cols': ['leased_gib'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'pre.frame', 'file': 'preload.csv', 'where': {'window': 'W1', 'value_b': 64},
     'cols': ['frame_bytes'], 'agg': 'first', 'fmt': '{:.0f}', 'group': True},
    {'key': 'pre.payload_min', 'file': 'preload.csv', 'where': {'window': 'W1'},
     'cols': ['payload_gib'], 'agg': 'min', 'fmt': '{:.2f}'},
    {'key': 'pre.payload_max', 'file': 'preload.csv', 'where': {'window': 'W1'},
     'cols': ['payload_gib'], 'agg': 'max', 'fmt': '{:.2f}'},
    # Campaign B.
    {'key': 'cb.write_ratio', 'file': 'campaignb-results.csv', 'where': {'workload': 'write'},
     'cols': ['ratio'], 'agg': 'first', 'fmt': '{:.1f}'},
    {'key': 'cb.get0_ratio', 'file': 'campaignb-results.csv', 'where': {'workload': 'read-get θ0'},
     'cols': ['ratio'], 'agg': 'first', 'fmt': '{:.1f}'},
    {'key': 'cb.get2_ratio', 'file': 'campaignb-results.csv', 'where': {'workload': 'read-get θ2'},
     'cols': ['ratio'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'cb.lt0_ratio', 'file': 'campaignb-results.csv', 'where': {'workload': 'mix50-lt θ0'},
     'cols': ['ratio'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'cb.kv_read64_ratio', 'file': 'campaignb-kv.csv', 'where': {'cell': 'read 64 B c8'},
     'cols': ['ratio'], 'agg': 'first', 'fmt': '{:.1f}'},
    {'key': 'cb.kv_put64_ratio', 'file': 'campaignb-kv.csv', 'where': {'cell': 'put 64 B c8'},
     'cols': ['ratio'], 'agg': 'first', 'fmt': '{:.1f}'},
    {'key': 'cb.mem_c8_cold', 'file': 'campaignb-memory.csv', 'where': {'cell': 'c8 cold, cache off'},
     'cols': ['ratio'], 'agg': 'first', 'fmt': '{:.1f}'},
    {'key': 'cb.mem_c8_cold_on', 'file': 'campaignb-memory.csv', 'where': {'cell': 'c8 cold, cache on'},
     'cols': ['ratio'], 'agg': 'first', 'fmt': '{:.1f}'},
    # Gap decomposition: measured completion wait, engine residual and client.
    {'key': 'gap.read_api_1o', 'file': 'gap-decomposition.csv',
     'where': {'op': 'read-uniform', 'value_b': 64, 'owners': 1}, 'cols': ['api_mean'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'gap.read_cq_1o', 'file': 'gap-decomposition.csv',
     'where': {'op': 'read-uniform', 'value_b': 64, 'owners': 1}, 'cols': ['cq_us'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'gap.read_api_5o', 'file': 'gap-decomposition.csv',
     'where': {'op': 'read-uniform', 'value_b': 64, 'owners': 5}, 'cols': ['api_mean'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'gap.read_cq_5o', 'file': 'gap-decomposition.csv',
     'where': {'op': 'read-uniform', 'value_b': 64, 'owners': 5}, 'cols': ['cq_us'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'gap.read_engine_5o', 'file': 'gap-decomposition.csv',
     'where': {'op': 'read-uniform', 'value_b': 64, 'owners': 5}, 'cols': ['engine_us'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'gap.read_client_5o', 'file': 'gap-decomposition.csv',
     'where': {'op': 'read-uniform', 'value_b': 64, 'owners': 5}, 'cols': ['client_us'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'gap.read8_api', 'file': 'gap-decomposition.csv',
     'where': {'op': 'read-uniform', 'value_b': 8192, 'owners': 5}, 'cols': ['api_mean'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'gap.read8_cq', 'file': 'gap-decomposition.csv',
     'where': {'op': 'read-uniform', 'value_b': 8192, 'owners': 5}, 'cols': ['cq_us'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'gap.put_api', 'file': 'gap-decomposition.csv',
     'where': {'op': 'put-new', 'value_b': 64, 'owners': 1}, 'cols': ['api_mean'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'gap.put_cq', 'file': 'gap-decomposition.csv',
     'where': {'op': 'put-new', 'value_b': 64, 'owners': 1}, 'cols': ['cq_us'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'gap.put_engine', 'file': 'gap-decomposition.csv',
     'where': {'op': 'put-new', 'value_b': 64, 'owners': 1}, 'cols': ['engine_us'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'gap.gm_api_1o', 'file': 'gap-decomposition.csv',
     'where': {'op': 'get_many-32', 'value_b': 64, 'owners': 1}, 'cols': ['api_mean'], 'agg': 'first', 'fmt': '{:.1f}'},
    {'key': 'gap.gm_cq_1o', 'file': 'gap-decomposition.csv',
     'where': {'op': 'get_many-32', 'value_b': 64, 'owners': 1}, 'cols': ['cq_us'], 'agg': 'first', 'fmt': '{:.1f}'},
    {'key': 'gap.gm_api_5o', 'file': 'gap-decomposition.csv',
     'where': {'op': 'get_many-32', 'value_b': 64, 'owners': 5}, 'cols': ['api_mean'], 'agg': 'first', 'fmt': '{:.1f}'},
    {'key': 'gap.gm_cq_5o', 'file': 'gap-decomposition.csv',
     'where': {'op': 'get_many-32', 'value_b': 64, 'owners': 5}, 'cols': ['cq_us'], 'agg': 'first', 'fmt': '{:.1f}'},
    {'key': 'gap.q6_api', 'file': 'gap-decomposition.csv',
     'where': {'op': 'q6-get', 'owners': 1}, 'cols': ['api_mean'], 'agg': 'first', 'fmt': '{:.1f}'},
    {'key': 'gap.q6_cq', 'file': 'gap-decomposition.csv',
     'where': {'op': 'q6-get', 'owners': 1}, 'cols': ['cq_us'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'gap.nat_read', 'file': 'gap-decomposition.csv',
     'where': {'op': 'read-uniform', 'value_b': 64, 'owners': 1}, 'cols': ['native_api'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'gap.nat_read8', 'file': 'gap-decomposition.csv',
     'where': {'op': 'read-uniform', 'value_b': 8192, 'owners': 5}, 'cols': ['native_api'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'gap.nat_put', 'file': 'gap-decomposition.csv',
     'where': {'op': 'put-new', 'value_b': 64, 'owners': 1}, 'cols': ['native_api'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'gap.nat_gm', 'file': 'gap-decomposition.csv',
     'where': {'op': 'get_many-32', 'value_b': 64, 'owners': 1}, 'cols': ['native_api'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'gap.nat_q6', 'file': 'gap-decomposition.csv',
     'where': {'op': 'q6-get', 'owners': 1}, 'cols': ['native_api'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'gap.coord_read', 'file': 'gap-decomposition.csv',
     'where': {'op': 'read-uniform', 'value_b': 64, 'owners': 5}, 'cols': ['coord_cpu_us'], 'agg': 'first', 'fmt': '{:.1f}'},
    {'key': 'gap.coord_put', 'file': 'gap-decomposition.csv',
     'where': {'op': 'put-new', 'value_b': 64, 'owners': 1}, 'cols': ['coord_cpu_us'], 'agg': 'first', 'fmt': '{:.1f}'},
    {'key': 'gap.owner_put', 'file': 'gap-decomposition.csv',
     'where': {'op': 'put-new', 'value_b': 64, 'owners': 1}, 'cols': ['owner_cpu_us'], 'agg': 'first', 'fmt': '{:.1f}'},
    {'key': 'gap.verbs_read', 'file': 'floors.csv', 'where': {'metric': 'rdma_read'},
     'cols': ['typical_us'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'gap.verbs_read_p99', 'file': 'floors.csv', 'where': {'metric': 'rdma_read'},
     'cols': ['p99_us'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'gap.verbs_send', 'file': 'floors.csv', 'where': {'metric': 'rdma_send'},
     'cols': ['typical_us'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'gap.verbs_send_p99', 'file': 'floors.csv', 'where': {'metric': 'rdma_send'},
     'cols': ['p99_us'], 'agg': 'first', 'fmt': '{:.2f}'},
    {'key': 'gap.ratio_read_1o', 'ratio': [
        {'file': 'gap-decomposition.csv', 'where': {'op': 'read-uniform', 'value_b': 64, 'owners': 1},
         'cols': ['api_mean'], 'agg': 'first'},
        {'file': 'gap-decomposition.csv', 'where': {'op': 'read-uniform', 'value_b': 64, 'owners': 1},
         'cols': ['native_api'], 'agg': 'first'}], 'fmt': '{:.1f}'},
    {'key': 'gap.ratio_read_5o', 'ratio': [
        {'file': 'gap-decomposition.csv', 'where': {'op': 'read-uniform', 'value_b': 64, 'owners': 5},
         'cols': ['api_mean'], 'agg': 'first'},
        {'file': 'gap-decomposition.csv', 'where': {'op': 'read-uniform', 'value_b': 64, 'owners': 5},
         'cols': ['native_api'], 'agg': 'first'}], 'fmt': '{:.1f}'},
    {'key': 'gap.ratio_put', 'ratio': [
        {'file': 'gap-decomposition.csv', 'where': {'op': 'put-new', 'value_b': 64, 'owners': 1},
         'cols': ['api_mean'], 'agg': 'first'},
        {'file': 'gap-decomposition.csv', 'where': {'op': 'put-new', 'value_b': 64, 'owners': 1},
         'cols': ['native_api'], 'agg': 'first'}], 'fmt': '{:.1f}'},
    {'key': 'gap.ratio_gm', 'ratio': [
        {'file': 'gap-decomposition.csv', 'where': {'op': 'get_many-32', 'value_b': 64, 'owners': 1},
         'cols': ['api_mean'], 'agg': 'first'},
        {'file': 'gap-decomposition.csv', 'where': {'op': 'get_many-32', 'value_b': 64, 'owners': 1},
         'cols': ['native_api'], 'agg': 'first'}], 'fmt': '{:.1f}'},
]

files = {name: TABLES[name] for name in TABLES}


def resolve(spec):
    if 'ratio' in spec:
        num, den = spec['ratio']
        return value(files[num['file']], num) / value(files[den['file']], den)
    return value(files[spec['file']], spec)


lines = [r'% Generated by make_tables.py from data/*.csv. Do not edit.']
seen = set()
for spec in SPECS:
    if spec['key'] in seen:
        continue
    seen.add(spec['key'])
    val = resolve(spec)
    lines.append(define(spec['key'], fmt(spec, val)))
(HERE / 'numbers.tex').write_text('\n'.join(lines) + '\n')

# Totals, parsed from the report by build_fair_inputs.py.
manifest = json.loads((HERE / 'inputs.json').read_text())
totals = manifest['totals']
extra = {
    'w.cells': '{}'.format(totals['cells_total']),
    'w.dist_cells': '{}'.format(totals['distributed_cells']),
    'w.nat_cells': '{}'.format(totals['native_cells']),
    'w.spend': '{:.2f}'.format(totals['spend_usd']),
}
with (HERE / 'numbers.tex').open('a') as handle:
    for key, text in extra.items():
        handle.write(define(key, text) + '\n')

(HERE / 'numbers-spec.json').write_text(json.dumps(
    {'specs': SPECS, 'totals': extra,
     'inputs': {'data/' + k: v for k, v in manifest['outputs'].items()}},
    indent=2) + '\n')


def num(text, digits=1, group=False):
    if isinstance(text, str):
        text = text.strip()
        if text.endswith('x'):
            text = text[:-1]
        text = text.replace(',', '')
    val = float(text)
    out = f'{val:,.{digits}f}' if group else f'{val:.{digits}f}'
    return out


def texlabel(text):
    return (text.replace('θ', r'$\theta$').replace('_', r'\_')
            .replace('×', r'$\times$'))


def table(name, header, body, align=None):
    cols = align or 'l' + 'r' * (len(header) - 1)
    out = [r'\begin{tabular}{' + cols + '}', r'\toprule',
           ' & '.join(header) + r' \\', r'\midrule']
    out.extend(' & '.join(row) + r' \\' for row in body)
    out.extend([r'\bottomrule', r'\end{tabular}'])
    (HERE / name).write_text('\n'.join(out) + '\n')


# Windows.
body = []
for row in TABLES['windows.csv']:
    arm = 'distributed' if 'distributed' in row['arm'] else 'native'
    body.append([row['window'], arm, row['owners'], row['cells'],
                 num(row['spend_usd'], 2)])
table('tab-windows.tex',
      ['Window', 'Arm', r'Owners', r'Cells', r'Spend (USD)'], body, 'lrrrr')

# Q1 rate.
q1 = TABLES['q1-rate.csv']
body = []
for b in ALL_B:
    for work, label in (('read-uniform', r'read, uniform'), ('put-new', r'put, new key'),
                        ('get_many-32', r'\texttt{get\_many}-32')):
        row = pick(q1, {'b': b, 'workload': work})
        assert len(row) == 1, (b, work)
        row = row[0]
        body.append([str(b), label, num(row['nat_o1'], 1, True),
                     num(row['dist_o1'], 1, True), num(row['dist_o5'], 1, True),
                     num(row['ratio_o1'], 2), num(row['ratio_o5'], 2)])
    if b != ALL_B[-1]:
        body.append([r'\addlinespace[2pt]', '', '', '', '', '', ''])
table('tab-q1-rate.tex',
      [r'B', r'Workload', r'Native', r'Dist.\ 1', r'Dist.\ 5',
       r'Native/Dist.\ 1', r'Native/Dist.\ 5'], body, 'llrrrrr')

# Q1 latency.
q1l = TABLES['q1-latency.csv']
body = []
for b in ALL_B:
    for work, label in (('read-uniform', r'read, uniform'), ('put-new', r'put, new key'),
                        ('get_many-32', r'\texttt{get\_many}-32')):
        row = pick(q1l, {'b': b, 'workload': work})[0]
        body.append([str(b), label,
                     num(row['nat_o1_p50']), num(row['nat_o1_p99']),
                     num(row['dist_o1_p50']), num(row['dist_o1_p99']),
                     num(row['dist_o5_p50']), num(row['dist_o5_p99'])])
    if b != ALL_B[-1]:
        body.append([r'\addlinespace[2pt]', '', '', '', '', '', '', ''])
table('tab-q1-latency.tex',
      [r'B', r'Workload', r'Native p50', r'Native p99', r'Dist.\ 1 p50',
       r'Dist.\ 1 p99', r'Dist.\ 5 p50', r'Dist.\ 5 p99'], body, 'llrrrrrr')

# Q2 read.
q2 = TABLES['q2-read.csv']
body = []
for offered in (10000, 50000, 100000):
    one = pick(q2, {'offered': offered, 'native_arm': 'o1', 'dist_window': 'W1'})[0]
    five = pick(q2, {'offered': offered, 'native_arm': 'o5', 'dist_window': 'W3'})[0]
    body.append([num(offered, 0, True), num(one['native_ok'], 1, True), num(one['native_api_p99']),
                 num(one['dist_ok'], 1, True), num(one['dist_api_p99']),
                 num(five['dist_ok'], 1, True), num(five['dist_api_p99']),
                 num(one['dist_rej'], 0, True), num(five['dist_rej'], 0, True)])
table('tab-q2-read.tex',
      [r'Offered/s', r'Native ok/s', r'Native p99', r'Dist.\ 1 ok/s',
       r'Dist.\ 1 p99', r'Dist.\ 5 ok/s', r'Dist.\ 5 p99', r'Rej.\ 1', r'Rej.\ 5'],
      body, 'lrrrrrrrr')

# Q2 put.
body = []
for row in TABLES['q2-put.csv']:
    body.append([num(row['offered'], 0, True), num(row['native_ok'], 1, True),
                 num(row['native_rej'], 0, True), num(row['native_api_p99']),
                 num(row['w1_ok'], 1, True), num(row['w1_rej'], 0, True),
                 num(row['w1_api_p99']), num(row['ratio'], 2)])
table('tab-q2-put.tex',
      [r'Offered/s', r'Native ok/s', r'Native rej.', r'Native p99',
       r'W1 ok/s', r'W1 rej.', r'W1 p99', r'Native/W1'], body, 'lrrrrrrr')

# Q5.
body = []
for row in TABLES['q5.csv']:
    body.append([row['batch'], row['c'], num(row['native_batches_s'], 1, True),
                 num(row['w1_batches_s'], 1, True), num(row['ratio'], 2),
                 num(row['native_api_p50'], 1, True), num(row['w1_api_p50'], 1, True)])
table('tab-q5.tex',
      [r'Batch', r'Callers', r'Native batches/s', r'W1 batches/s',
       r'Native/W1', r'Native p50', r'W1 p50'], body, 'rrrrrrr')

# Q6.
body = []
for row in TABLES['q6.csv']:
    body.append([row['depth'], row['native_arm'] + '/' + row['dist_window'],
                 num(row['nat_ops'], 1, True), num(row['dist_ops'], 1, True),
                 num(row['ratio'], 2), num(row['nat_commits'], 1),
                 num(row['dist_commits'], 1), num(row['nat_get_p50']),
                 num(row['dist_get_p50'])])
table('tab-q6.tex',
      [r'Depth', r'Arm', r'Native ops/s', r'Dist.\ ops/s', r'Ratio',
       r'Native commits/s', r'Dist.\ commits/s', r'Native get p50', r'Dist.\ get p50'],
      body, 'llrrrrrrr')

# Pack: window-1 matched pairs.
body = []
for cell in ('Q1 64 B', 'Q1 1 KiB', 'Q2 10k', 'Q2 50k', 'Q2 100k'):
    for arm in ('off', 'pack'):
        row = pick(TABLES['pack-pairs.csv'], {'window': 'W1', 'cell': cell, 'arm': arm})[0]
        ns = num(row['page_bytes_per_payload'], 2) if arm == 'pack' else '0'
        body.append([cell, arm, num(row['lease_amp'], 3 if (cell == 'Q1 1 KiB' and arm == 'pack') else 2),
                     ns, num(row['device_per_payload'], 2),
                     num(row['owner_peak_GiB'], 2), num(row['ops_per_s'], 1, True),
                     num(row['rejected'], 0, True), num(row['api_p99_us'])])
    if cell != 'Q2 100k':
        body.append([r'\addlinespace[2pt]', '', '', '', '', '', '', '', ''])
table('tab-pack.tex',
      [r'Pair', r'Arm', r'Lease', r'Namespace', r'SSD', r'Owner peak',
       r'Ops/s', r'Rejected', r'API p99'], body, 'llrrrrrrr')

# Owners.
body = []
for row, mem in zip(TABLES['owner-q1.csv'], []):
    pass
read1024 = pick(TABLES['owner-q1.csv'], {'b': 1024, 'workload': 'read-uniform'})[0]
get1024 = pick(TABLES['owner-q1.csv'], {'b': 1024, 'workload': 'get_many-32'})[0]
put1024 = pick(TABLES['owner-q1.csv'], {'b': 1024, 'workload': 'put-new'})[0]
mem = {int(r['owners']): r for r in TABLES['owner-memory.csv']}
for owners, col in ((1, 'w1'), (2, 'w2'), (5, 'w3')):
    ratio_col = 'w2_w1' if owners == 2 else 'w3_w1'
    body.append([str(owners), num(read1024[col], 1, True),
                 '1.00' if owners == 1 else num(read1024[ratio_col], 2),
                 num(get1024[col], 1, True),
                 '1.00' if owners == 1 else num(get1024[ratio_col], 2),
                 num(put1024[col], 1, True),
                 '1.00' if owners == 1 else num(put1024[ratio_col], 2),
                 mem[owners]['peak_high_gib'] if owners < 5 else
                 mem[owners]['peak_low_gib'] + '--' + mem[owners]['peak_high_gib'],
                 mem[owners]['dev_high'] if owners == 1 else mem[owners]['dev_high']])
table('tab-owners.tex',
      [r'Owners', r'Read 1 KiB/s', r'Read gain', r'\texttt{get\_many}/s',
       r'\texttt{get\_many} gain', r'Put/s', r'Put gain', r'Owner peak GiB',
       r'Device reads/op'], body, 'rrrrrrrrr')

# Memory layout.
body = []
for row in TABLES['preload.csv']:
    body.append([row['window'], row['value_b'], num(row['keys'], 0, True),
                 num(row['leased_gib'], 2), num(row['frame_bytes'], 0, True),
                 num(row['payload_gib'], 2), num(row['owner_peak_gib'], 2),
                 num(row['api_p99'])])
table('tab-preload.tex',
      [r'Window', r'Value B', r'Keys', r'Leased GiB', r'Frame B',
       r'Payload GiB', r'Owner peak GiB', r'API p99'], body, 'lrrrrrrr')

# Gap decomposition.
gap = TABLES['gap-decomposition.csv']
gap_rows = [('read 64 B', 'read-uniform', 64, 5), ('read 64 B, cap hit', 'read-uniform', 64, 1),
            ('read 8 KiB', 'read-uniform', 8192, 5),
            ('put 64 B', 'put-new', 64, 1), ('put 64 B, 5 owners', 'put-new', 64, 5),
            (r'get\_many-32', 'get_many-32', 64, 1), (r'get\_many-32, 5 owners', 'get_many-32', 64, 5),
            ('Q6 get', 'q6-get', 1024, 1)]
body = []
for label, op, value, owners in gap_rows:
    row = pick(gap, {'op': op, 'value_b': value, 'owners': owners})[0]
    api = float(row['api_mean'])
    native = float(row['native_api'])
    body.append([label, str(owners), num(row['api_mean'], 2), num(row['cq_us'], 2),
                 num(row['engine_us'], 2),
                 num(row['client_us'], 2) if row['client_us'] else 'n/c',
                 num(row['native_api'], 2), num(api / native, 1)])
table('tab-gap.tex',
      [r'Operation', r'Owners', r'API mean', r'NVMe-oF', r'Engine', r'Client',
       r'Native', r'Ratio'], body, 'lrrrrrrr')

# Campaign B.
keep = ['fill', 'write', 'read-get θ0', 'read-get θ2', 'read-exists θ2',
        'mix50-get θ0', 'mix50-get θ2', 'mix50-lt θ0', 'mix50-lt θ2']
body = []
for row in TABLES['campaignb-results.csv']:
    if row['workload'] in keep:
        body.append([row['workload'].replace('θ', r'$\theta$'), num(row['native1k'], 1, True),
                     num(row['dist1k'], 1, True), num(row['ratio'], 2)])
table('tab-campaignb.tex',
      [r'Workload', r'Native 1 KiB ops/s', r'Distributed 1 KiB ops/s', r'Native/Dist.'],
      body, 'lrrr')

body = []
for row in TABLES['campaignb-kv.csv']:
    body.append([texlabel(row["cell"]), num(row['native_rate'], 1, True),
                 num(row['dist_rate'], 1, True), num(row['ratio'], 2)])
body.append([r'\midrule', '', '', ''])
for row in TABLES['campaignb-memory.csv']:
    body.append([r'K3 ' + texlabel(row["cell"]), num(row['native_rate'], 1, True),
                 num(row['dist_rate'], 1, True), num(row['ratio'], 2)])
table('tab-campaignb-kv.tex',
      [r'Cell', r'Native ops/s', r'Distributed ops/s', r'Native/Dist.'], body, 'lrrr')

print('wrote numbers.tex, numbers-spec.json and tables')
