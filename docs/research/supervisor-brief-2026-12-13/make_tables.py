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
    'gap-decomposition.csv', 'floors.csv', 'gcp-poll-diag1.csv',
    'gcp-poll-3r.csv', 'gcp-q2-8shard.csv', 'gcp-q5b-c16.csv',
    'gcp-q6-concurrent.csv', 'gcp-pub.csv', 'gcp-spin.csv',
    'gcp-spin-cpu.csv', 'gcp-q2-3r.csv', 'gcp-q5-3r.csv', 'gcp-q6-3r.csv',
    'gcp-floors.csv', 'gcp-trace.csv', 'par-windows.csv', 'par-summary.csv',
    'par-fill.csv', 'par-reopen.csv', 'par-load-1k.csv', 'par-load-64k.csv',
    'par-lat-1k.csv', 'par-lat-64k.csv', 'par-cross.csv', 'par-hit.csv',
    'par-hit-device.csv', 'par-footprint.csv', 'par-replay.csv',
    'par-spread.csv')}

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

# ------------------------------------------------- GCP fixes and parallel regime


def picker(file, where, col, agg='first'):
    return {'file': file, 'where': where, 'cols': [col], 'agg': agg}


def macro(key, file, where, col, **kw):
    spec = {'key': key}
    spec.update(picker(file, where, col))
    spec.update(kw)
    return spec


def pair(key, kind, first, second, **kw):
    spec = {'key': key, kind: [picker(*first), picker(*second)]}
    spec.update(kw)
    return spec


SPECS += [
    # Polling, three repetitions (one owner).
    macro('fix.poll_read_int', 'gcp-poll-3r.csv',
          {'cell': 'read 1 KiB c1', 'arm': 'interrupt'}, 'rate_mean',
          fmt='{:.1f}', group=True),
    macro('fix.poll_read_poll', 'gcp-poll-3r.csv',
          {'cell': 'read 1 KiB c1', 'arm': 'live_poll_queues 2'}, 'rate_mean',
          fmt='{:.1f}', group=True),
    macro('fix.poll_read_nat', 'gcp-poll-3r.csv',
          {'cell': 'read 1 KiB c1', 'arm': 'native'}, 'rate_mean',
          fmt='{:.1f}', group=True),
    macro('fix.poll_read_p50_int', 'gcp-poll-3r.csv',
          {'cell': 'read 1 KiB c1', 'arm': 'interrupt'}, 'p50', fmt='{:.1f}'),
    macro('fix.poll_read_p50_poll', 'gcp-poll-3r.csv',
          {'cell': 'read 1 KiB c1', 'arm': 'live_poll_queues 2'}, 'p50', fmt='{:.1f}'),
    macro('fix.poll_read_p99_int', 'gcp-poll-3r.csv',
          {'cell': 'read 1 KiB c1', 'arm': 'interrupt'}, 'p99', fmt='{:.1f}'),
    macro('fix.poll_read_p99_poll', 'gcp-poll-3r.csv',
          {'cell': 'read 1 KiB c1', 'arm': 'live_poll_queues 2'}, 'p99', fmt='{:.1f}'),
    macro('fix.poll_read_p999_poll', 'gcp-poll-3r.csv',
          {'cell': 'read 1 KiB c1', 'arm': 'live_poll_queues 2'}, 'p999', fmt='{:.1f}'),
    pair('fix.poll_read_gain', 'delta',
         ('gcp-poll-3r.csv', {'cell': 'read 1 KiB c1', 'arm': 'live_poll_queues 2'}, 'rate_mean'),
         ('gcp-poll-3r.csv', {'cell': 'read 1 KiB c1', 'arm': 'interrupt'}, 'rate_mean'),
         scale=100, fmt='{:+.1f}'),
    macro('fix.poll_gm_int', 'gcp-poll-3r.csv',
          {'cell': 'get_many-32, 64 B, c1', 'arm': 'interrupt'}, 'rate_mean',
          fmt='{:.1f}', group=True),
    macro('fix.poll_gm_poll', 'gcp-poll-3r.csv',
          {'cell': 'get_many-32, 64 B, c1', 'arm': 'live_poll_queues 4'}, 'rate_mean',
          fmt='{:.1f}', group=True),
    pair('fix.poll_gm_gain', 'delta',
         ('gcp-poll-3r.csv', {'cell': 'get_many-32, 64 B, c1', 'arm': 'live_poll_queues 4'}, 'rate_mean'),
         ('gcp-poll-3r.csv', {'cell': 'get_many-32, 64 B, c1', 'arm': 'interrupt'}, 'rate_mean'),
         scale=100, fmt='{:+.1f}'),
    macro('fix.poll_gm_p50_int', 'gcp-poll-3r.csv',
          {'cell': 'get_many-32, 64 B, c1', 'arm': 'interrupt'}, 'p50', fmt='{:.1f}'),
    macro('fix.poll_gm_p50_poll', 'gcp-poll-3r.csv',
          {'cell': 'get_many-32, 64 B, c1', 'arm': 'live_poll_queues 4'}, 'p50', fmt='{:.1f}'),
    macro('fix.poll_gm_p99_poll', 'gcp-poll-3r.csv',
          {'cell': 'get_many-32, 64 B, c1', 'arm': 'live_poll_queues 4'}, 'p99', fmt='{:.1f}'),
    macro('fix.poll_gm_nat', 'gcp-poll-3r.csv',
          {'cell': 'get_many-32, 64 B, c1', 'arm': 'native'}, 'rate_mean',
          fmt='{:.1f}', group=True),
    # Polling, diag1 (one repetition, one owner).
    macro('fix.poll_put_int', 'gcp-poll-diag1.csv', {'cell': 'put 1 KiB c1'}, 'int_rate',
          fmt='{:.1f}', group=True),
    macro('fix.poll_put_poll', 'gcp-poll-diag1.csv', {'cell': 'put 1 KiB c1'}, 'poll_rate',
          fmt='{:.1f}', group=True),
    macro('fix.poll_put_p50_int', 'gcp-poll-diag1.csv', {'cell': 'put 1 KiB c1'}, 'int_p50',
          fmt='{:.1f}'),
    macro('fix.poll_put_p50_poll', 'gcp-poll-diag1.csv', {'cell': 'put 1 KiB c1'}, 'poll_p50',
          fmt='{:.1f}'),
    pair('fix.poll_put_gain', 'delta',
         ('gcp-poll-diag1.csv', {'cell': 'put 1 KiB c1'}, 'poll_rate'),
         ('gcp-poll-diag1.csv', {'cell': 'put 1 KiB c1'}, 'int_rate'),
         scale=100, fmt='{:+.1f}'),
    macro('fix.poll_read16_int', 'gcp-poll-diag1.csv', {'cell': 'read 1 KiB c16'}, 'int_rate',
          fmt='{:.1f}', group=True),
    macro('fix.poll_read16_poll', 'gcp-poll-diag1.csv', {'cell': 'read 1 KiB c16'}, 'poll_rate',
          fmt='{:.1f}', group=True),
    macro('fix.poll_gm16_int', 'gcp-poll-diag1.csv', {'cell': 'get_many-32 c16'}, 'int_rate',
          fmt='{:.1f}', group=True),
    macro('fix.poll_gm16_poll', 'gcp-poll-diag1.csv', {'cell': 'get_many-32 c16'}, 'poll_rate',
          fmt='{:.1f}', group=True),
    macro('fix.poll_gm16_p50_int', 'gcp-poll-diag1.csv', {'cell': 'get_many-32 c16'}, 'int_p50',
          fmt='{:.1f}'),
    pair('fix.poll_gm16_gain', 'delta',
         ('gcp-poll-diag1.csv', {'cell': 'get_many-32 c16'}, 'poll_rate'),
         ('gcp-poll-diag1.csv', {'cell': 'get_many-32 c16'}, 'int_rate'),
         scale=100, fmt='{:+.1f}'),
    # Parallel publication at 36 callers, five owners (three repetitions).
    macro('fix.pub_serial', 'gcp-pub.csv', {'arm': 'serial publication'}, 'rate_mean',
          fmt='{:.1f}', group=True),
    macro('fix.pub_parallel', 'gcp-pub.csv', {'arm': 'parallel publication'}, 'rate_mean',
          fmt='{:.1f}', group=True),
    macro('fix.pub_nat', 'gcp-pub.csv', {'arm': 'native'}, 'rate_mean',
          fmt='{:.1f}', group=True),
    pair('fix.pub_gain', 'delta',
         ('gcp-pub.csv', {'arm': 'parallel publication'}, 'rate_mean'),
         ('gcp-pub.csv', {'arm': 'serial publication'}, 'rate_mean'),
         scale=100, fmt='{:+.1f}'),
    macro('fix.pub_p50_serial', 'gcp-pub.csv', {'arm': 'serial publication'}, 'p50', fmt='{:.1f}'),
    macro('fix.pub_p50_parallel', 'gcp-pub.csv', {'arm': 'parallel publication'}, 'p50', fmt='{:.1f}'),
    macro('fix.pub_p99_serial', 'gcp-pub.csv', {'arm': 'serial publication'}, 'p99', fmt='{:.1f}'),
    macro('fix.pub_p99_parallel', 'gcp-pub.csv', {'arm': 'parallel publication'}, 'p99', fmt='{:.1f}'),
    pair('fix.pub_nat_ratio', 'ratio',
         ('gcp-pub.csv', {'arm': 'native'}, 'rate_mean'),
         ('gcp-pub.csv', {'arm': 'parallel publication'}, 'rate_mean'),
         fmt='{:.2f}'),
    # Parallel publication at 16 callers, batch 32 (diag1).
    macro('fix.pub16_serial', 'gcp-q5b-c16.csv', {'arm': 'serial publication'}, 'batches_s',
          fmt='{:.1f}', group=True),
    macro('fix.pub16_parallel', 'gcp-q5b-c16.csv', {'arm': 'parallel publication'}, 'batches_s',
          fmt='{:.1f}', group=True),
    macro('fix.pub16_nat', 'gcp-q5b-c16.csv', {'arm': 'native'}, 'batches_s',
          fmt='{:.1f}', group=True),
    pair('fix.pub16_gain', 'delta',
         ('gcp-q5b-c16.csv', {'arm': 'parallel publication'}, 'batches_s'),
         ('gcp-q5b-c16.csv', {'arm': 'serial publication'}, 'batches_s'),
         scale=100, fmt='{:+.1f}'),
    macro('fix.pub16_p50_serial', 'gcp-q5b-c16.csv', {'arm': 'serial publication'}, 'p50',
          fmt='{:.1f}'),
    macro('fix.pub16_p50_parallel', 'gcp-q5b-c16.csv', {'arm': 'parallel publication'}, 'p50',
          fmt='{:.1f}'),
    # Hand-off spin at 16 callers (three repetitions).
    macro('fix.spin_control', 'gcp-spin.csv', {'arm': 'control (live_poll_queues 0)'},
          'rate_mean', fmt='{:.1f}', group=True),
    macro('fix.spin_arm', 'gcp-spin.csv', {'arm': 'inbox_spin_us 20, ack_spin_us 0'},
          'rate_mean', fmt='{:.1f}', group=True),
    macro('fix.spin_nat', 'gcp-spin.csv', {'arm': 'native'}, 'rate_mean',
          fmt='{:.1f}', group=True),
    pair('fix.spin_gain', 'delta',
         ('gcp-spin.csv', {'arm': 'inbox_spin_us 20, ack_spin_us 0'}, 'rate_mean'),
         ('gcp-spin.csv', {'arm': 'control (live_poll_queues 0)'}, 'rate_mean'),
         scale=100, fmt='{:+.1f}'),
    macro('fix.spin_p50_control', 'gcp-spin.csv', {'arm': 'control (live_poll_queues 0)'},
          'p50', fmt='{:.1f}'),
    macro('fix.spin_p50_arm', 'gcp-spin.csv', {'arm': 'inbox_spin_us 20, ack_spin_us 0'},
          'p50', fmt='{:.1f}'),
    macro('fix.spin_cpu_control', 'gcp-spin-cpu.csv',
          {'arm': 'control, live_poll_queues 0'}, 'cpu_mean', fmt='{:.2f}'),
    macro('fix.spin_cpu_arm', 'gcp-spin-cpu.csv', {'arm': 'inbox_spin_us 20'},
          'cpu_mean', fmt='{:.2f}'),
    # Q2 at 8 client shards, diag1.
    macro('fix.q2_dist_read', 'gcp-q2-8shard.csv', {'arm': 'dist read 1 KiB'}, 'realized',
          fmt='{:.1f}', group=True),
    macro('fix.q2_dist_put', 'gcp-q2-8shard.csv', {'arm': 'dist put 64 B'}, 'realized',
          fmt='{:.1f}', group=True),
    macro('fix.q2_nat_read', 'gcp-q2-8shard.csv', {'arm': 'native read 1 KiB'}, 'realized',
          fmt='{:.1f}', group=True),
    macro('fix.q2_nat_put', 'gcp-q2-8shard.csv', {'arm': 'native put 64 B'}, 'realized',
          fmt='{:.1f}', group=True),
    macro('fix.q2_dist_read_inflight', 'gcp-q2-8shard.csv', {'arm': 'dist read 1 KiB'},
          'inflight', fmt='{:.2f}'),
    macro('fix.q2_dist_put_inflight', 'gcp-q2-8shard.csv', {'arm': 'dist put 64 B'},
          'inflight', fmt='{:.2f}'),
    macro('fix.q2_dist_read_p50', 'gcp-q2-8shard.csv', {'arm': 'dist read 1 KiB'},
          'p50', fmt='{:.1f}'),
    macro('fix.q2_dist_put_p50', 'gcp-q2-8shard.csv', {'arm': 'dist put 64 B'},
          'p50', fmt='{:.1f}'),
    # Q2 with 8 shards, 400,000 and 800,000 offered (three repetitions).
    macro('fix.q2_1o_400', 'gcp-q2-3r.csv',
          {'cell': 'read 1 KiB, 1 owner', 'offered': 400000}, 'realized_mean',
          fmt='{:.1f}', group=True),
    macro('fix.q2_1o_800', 'gcp-q2-3r.csv',
          {'cell': 'read 1 KiB, 1 owner', 'offered': 800000}, 'realized_mean',
          fmt='{:.1f}', group=True),
    macro('fix.q2_5o_400', 'gcp-q2-3r.csv',
          {'cell': 'read 1 KiB, 5 owners', 'offered': 400000}, 'realized_mean',
          fmt='{:.1f}', group=True),
    macro('fix.q2_5o_800', 'gcp-q2-3r.csv',
          {'cell': 'read 1 KiB, 5 owners', 'offered': 800000}, 'realized_mean',
          fmt='{:.1f}', group=True),
    pair('fix.q2_5o_gain_400', 'delta',
         ('gcp-q2-3r.csv', {'cell': 'read 1 KiB, 5 owners', 'offered': 400000}, 'realized_mean'),
         ('gcp-q2-3r.csv', {'cell': 'read 1 KiB, 1 owner', 'offered': 400000}, 'realized_mean'),
         scale=100, fmt='{:+.1f}'),
    pair('fix.q2_5o_gain_800', 'delta',
         ('gcp-q2-3r.csv', {'cell': 'read 1 KiB, 5 owners', 'offered': 800000}, 'realized_mean'),
         ('gcp-q2-3r.csv', {'cell': 'read 1 KiB, 1 owner', 'offered': 800000}, 'realized_mean'),
         scale=100, fmt='{:+.1f}'),
    macro('fix.q2_put5_400', 'gcp-q2-3r.csv',
          {'cell': 'put-new 64 B, 5 owners', 'offered': 400000}, 'realized_mean',
          fmt='{:.1f}', group=True),
    macro('fix.q2_put5_800', 'gcp-q2-3r.csv',
          {'cell': 'put-new 64 B, 5 owners', 'offered': 800000}, 'realized_mean',
          fmt='{:.1f}', group=True),
    macro('fix.q2_inflight_max', 'gcp-q2-3r.csv',
          {'cell': 'put-new 64 B, 5 owners', 'offered': 800000}, 'inflight', fmt='{:.2f}'),
    macro('fix.q2_nat_read_800', 'gcp-q2-3r.csv',
          {'cell': 'read 1 KiB, native', 'offered': 800000}, 'realized_mean',
          fmt='{:.1f}', group=True),
    # Q5 put_batch 32 (three repetitions, one owner).
    macro('fix.q5_c1_dist', 'gcp-q5-3r.csv', {'cell': 'distributed c1'}, 'batches_mean',
          fmt='{:.1f}', group=True),
    macro('fix.q5_c1_nat', 'gcp-q5-3r.csv', {'cell': 'native c1'}, 'batches_mean',
          fmt='{:.1f}', group=True),
    macro('fix.q5_c16_dist', 'gcp-q5-3r.csv', {'cell': 'distributed c16'}, 'batches_mean',
          fmt='{:.1f}', group=True),
    macro('fix.q5_c16_nat', 'gcp-q5-3r.csv', {'cell': 'native c16'}, 'batches_mean',
          fmt='{:.1f}', group=True),
    pair('fix.q5_c16_nat_ratio', 'ratio',
         ('gcp-q5-3r.csv', {'cell': 'native c16'}, 'batches_mean'),
         ('gcp-q5-3r.csv', {'cell': 'distributed c16'}, 'batches_mean'),
         fmt='{:.2f}'),
    macro('fix.q5_c16_inflight', 'gcp-q5-3r.csv', {'cell': 'distributed c16'}, 'inflight',
          fmt='{:.2f}'),
    # Q6 concurrent get, diag1.
    macro('fix.q6_dist', 'gcp-q6-concurrent.csv', {'backend': 'distributed'}, 'total_calls_s',
          fmt='{:.1f}', group=True),
    macro('fix.q6_nat', 'gcp-q6-concurrent.csv', {'backend': 'native'}, 'total_calls_s',
          fmt='{:.1f}', group=True),
    pair('fix.q6_ratio', 'ratio',
         ('gcp-q6-concurrent.csv', {'backend': 'native'}, 'total_calls_s'),
         ('gcp-q6-concurrent.csv', {'backend': 'distributed'}, 'total_calls_s'),
         fmt='{:.2f}'),
    macro('fix.q6_get_dist', 'gcp-q6-concurrent.csv', {'backend': 'distributed'}, 'get_p50',
          fmt='{:.1f}'),
    macro('fix.q6_get_nat', 'gcp-q6-concurrent.csv', {'backend': 'native'}, 'get_p50',
          fmt='{:.1f}'),
    macro('fix.q6_commit_dist', 'gcp-q6-concurrent.csv', {'backend': 'distributed'},
          'commit_p50', fmt='{:.1f}'),
    macro('fix.q6_inflight', 'gcp-q6-concurrent.csv', {'backend': 'distributed'}, 'inflight',
          fmt='{:.2f}'),
    # Q6 depth 4, 6,144 repetitions (three repetitions).
    macro('fix.q6r_c1_dist', 'gcp-q6-3r.csv', {'cell': 'c1 distributed'}, 'calls_mean',
          fmt='{:.1f}', group=True),
    macro('fix.q6r_c1_nat', 'gcp-q6-3r.csv', {'cell': 'c1 native'}, 'calls_mean',
          fmt='{:.1f}', group=True),
    macro('fix.q6r_c8_dist', 'gcp-q6-3r.csv', {'cell': 'c8 distributed'}, 'calls_mean',
          fmt='{:.1f}', group=True),
    macro('fix.q6r_c8_nat', 'gcp-q6-3r.csv', {'cell': 'c8 native'}, 'calls_mean',
          fmt='{:.1f}', group=True),
    pair('fix.q6r_c1_ratio', 'ratio',
         ('gcp-q6-3r.csv', {'cell': 'c1 native'}, 'calls_mean'),
         ('gcp-q6-3r.csv', {'cell': 'c1 distributed'}, 'calls_mean'), fmt='{:.2f}'),
    pair('fix.q6r_c8_ratio', 'ratio',
         ('gcp-q6-3r.csv', {'cell': 'c8 native'}, 'calls_mean'),
         ('gcp-q6-3r.csv', {'cell': 'c8 distributed'}, 'calls_mean'), fmt='{:.2f}'),
    pair('fix.q6r_scale_dist', 'ratio',
         ('gcp-q6-3r.csv', {'cell': 'c8 distributed'}, 'calls_mean'),
         ('gcp-q6-3r.csv', {'cell': 'c1 distributed'}, 'calls_mean'), fmt='{:.2f}'),
    macro('fix.q6r_get_p99_c8', 'gcp-q6-3r.csv', {'cell': 'c8 distributed'}, 'get_p99',
          fmt='{:.1f}'),
    macro('fix.q6r_get_p50_c1', 'gcp-q6-3r.csv', {'cell': 'c1 distributed'}, 'get_p50',
          fmt='{:.1f}'),
    # Kernel floors, r1 and r2 (three repetitions with r0 in the table).
    macro('fix.floor_read_qd1_int_iops_lo', 'gcp-floors.csv',
          {'pattern': 'read', 'mode': 'interrupt', 'qd': 1}, 'iops_r1',
          fmt='{:.1f}', group=True),
    macro('fix.floor_read_qd1_int_iops_hi', 'gcp-floors.csv',
          {'pattern': 'read', 'mode': 'interrupt', 'qd': 1}, 'iops_r2',
          fmt='{:.1f}', group=True),
    macro('fix.floor_read_qd1_int_p50', 'gcp-floors.csv',
          {'pattern': 'read', 'mode': 'interrupt', 'qd': 1}, 'p50_r1', fmt='{:.1f}'),
    macro('fix.floor_read_qd1_poll_iops_lo', 'gcp-floors.csv',
          {'pattern': 'read', 'mode': 'polled', 'qd': 1}, 'iops_r1',
          fmt='{:.1f}', group=True),
    macro('fix.floor_read_qd1_poll_iops_hi', 'gcp-floors.csv',
          {'pattern': 'read', 'mode': 'polled', 'qd': 1}, 'iops_r2',
          fmt='{:.1f}', group=True),
    macro('fix.floor_read_qd1_poll_p50_lo', 'gcp-floors.csv',
          {'pattern': 'read', 'mode': 'polled', 'qd': 1}, 'p50_r1', fmt='{:.1f}'),
    macro('fix.floor_read_qd1_poll_p50_hi', 'gcp-floors.csv',
          {'pattern': 'read', 'mode': 'polled', 'qd': 1}, 'p50_r2', fmt='{:.1f}'),
    {'key': 'fix.floor_read_ceiling_lo', 'file': 'gcp-floors.csv',
     'where': {'pattern': 'read'}, 'where_in': {'qd': [4, 16]},
     'cols': ['iops_r1', 'iops_r2'], 'agg': 'min', 'fmt': '{:.1f}', 'group': True},
    {'key': 'fix.floor_read_ceiling_hi', 'file': 'gcp-floors.csv',
     'where': {'pattern': 'read'}, 'where_in': {'qd': [4, 16]},
     'cols': ['iops_r1', 'iops_r2'], 'agg': 'max', 'fmt': '{:.1f}', 'group': True},
    macro('fix.floor_write_qd1_int_p50_lo', 'gcp-floors.csv',
          {'pattern': 'write', 'mode': 'interrupt', 'qd': 1}, 'p50_r2', fmt='{:.1f}'),
    macro('fix.floor_write_qd1_int_p50_hi', 'gcp-floors.csv',
          {'pattern': 'write', 'mode': 'interrupt', 'qd': 1}, 'p50_r1', fmt='{:.1f}'),
    macro('fix.floor_write_qd1_poll_p50', 'gcp-floors.csv',
          {'pattern': 'write', 'mode': 'polled', 'qd': 1}, 'p50_r1', fmt='{:.1f}'),
    macro('fix.trace_host_int_lo', 'gcp-trace.csv', {'mode': 'interrupt'}, 'host_mean',
          agg='min', where_in={'rep': ['r1', 'r2']}, fmt='{:.1f}'),
    macro('fix.trace_host_int_hi', 'gcp-trace.csv', {'mode': 'interrupt'}, 'host_mean',
          agg='max', where_in={'rep': ['r1', 'r2']}, fmt='{:.1f}'),
    macro('fix.trace_host_poll_lo', 'gcp-trace.csv', {'mode': 'polled'}, 'host_mean',
          agg='min', where_in={'rep': ['r1', 'r2']}, fmt='{:.1f}'),
    macro('fix.trace_host_poll_hi', 'gcp-trace.csv', {'mode': 'polled'}, 'host_mean',
          agg='max', where_in={'rep': ['r1', 'r2']}, fmt='{:.1f}'),
    macro('fix.trace_target_lo', 'gcp-trace.csv', {'mode': 'interrupt'}, 'target_mean',
          agg='min', where_in={'rep': ['r1', 'r2']}, fmt='{:.2f}'),
    macro('fix.trace_target_hi', 'gcp-trace.csv', {'mode': 'interrupt'}, 'target_mean',
          agg='max', where_in={'rep': ['r1', 'r2']}, fmt='{:.2f}'),
    pair('fix.read_engine_int', 'diff',
         ('gcp-poll-diag1.csv', {'cell': 'read 1 KiB c1'}, 'int_p50'),
         ('gcp-floors.csv', {'pattern': 'read', 'mode': 'interrupt', 'qd': 1}, 'p50_r1'),
         fmt='{:.2f}'),
    pair('fix.read_residual_lo', 'diff',
         ('gcp-poll-diag1.csv', {'cell': 'read 1 KiB c1'}, 'poll_p50'),
         ('gcp-floors.csv', {'pattern': 'read', 'mode': 'polled', 'qd': 1}, 'p50_r2'),
         fmt='{:.2f}'),
    pair('fix.read_residual_hi', 'diff',
         ('gcp-poll-diag1.csv', {'cell': 'read 1 KiB c1'}, 'poll_p50'),
         ('gcp-floors.csv', {'pattern': 'read', 'mode': 'polled', 'qd': 1}, 'p50_r1'),
         fmt='{:.2f}'),
    # Parallel regime: throughput, per-host and per-dollar ratios.
    macro('par.dist_read64k_c64', 'par-cross.csv', {'workload': '64 KiB read c64'}, 'dist',
          fmt='{:.1f}', group=True),
    macro('par.nat16_read64k_c64', 'par-cross.csv', {'workload': '64 KiB read c64'}, 'nat16',
          fmt='{:.1f}', group=True),
    macro('par.nat48_read64k_c64', 'par-cross.csv', {'workload': '64 KiB read c64'}, 'nat48',
          fmt='{:.1f}', group=True),
    macro('par.ratio_read64k_c64', 'par-cross.csv', {'workload': '64 KiB read c64'}, 'dist_16',
          fmt='{:.3f}'),
    macro('par.ratio48_read64k_c64', 'par-cross.csv', {'workload': '64 KiB read c64'}, 'dist_48',
          fmt='{:.3f}'),
    macro('par.dist_over64k_c64', 'par-cross.csv', {'workload': '64 KiB write c64'}, 'dist',
          fmt='{:.1f}', group=True),
    macro('par.nat16_over64k_c64', 'par-cross.csv', {'workload': '64 KiB write c64'}, 'nat16',
          fmt='{:.1f}', group=True),
    macro('par.nat48_over64k_c64', 'par-cross.csv', {'workload': '64 KiB write c64'}, 'nat48',
          fmt='{:.1f}', group=True),
    macro('par.ratio_over64k_c64', 'par-cross.csv', {'workload': '64 KiB write c64'}, 'dist_16',
          fmt='{:.3f}'),
    macro('par.ratio48_over64k_c64', 'par-cross.csv', {'workload': '64 KiB write c64'}, 'dist_48',
          fmt='{:.3f}'),
    macro('par.dist_mix64k_c16', 'par-cross.csv', {'workload': '64 KiB mix50 c16'}, 'dist',
          fmt='{:.1f}', group=True),
    macro('par.nat16_mix64k_c16', 'par-cross.csv', {'workload': '64 KiB mix50 c16'}, 'nat16',
          fmt='{:.1f}', group=True),
    macro('par.nat48_mix64k_c16', 'par-cross.csv', {'workload': '64 KiB mix50 c16'}, 'nat48',
          fmt='{:.1f}', group=True),
    macro('par.ratio_mix64k_c16', 'par-cross.csv', {'workload': '64 KiB mix50 c16'}, 'dist_16',
          fmt='{:.3f}'),
    macro('par.ratio48_mix64k_c16', 'par-cross.csv', {'workload': '64 KiB mix50 c16'}, 'dist_48',
          fmt='{:.3f}'),
    macro('par.dist_read1k_c64', 'par-cross.csv', {'workload': '1 KiB read c64'}, 'dist',
          fmt='{:.1f}', group=True),
    macro('par.nat16_read1k_c64', 'par-cross.csv', {'workload': '1 KiB read c64'}, 'nat16',
          fmt='{:.1f}', group=True),
    macro('par.nat48_read1k_c64', 'par-cross.csv', {'workload': '1 KiB read c64'}, 'nat48',
          fmt='{:.1f}', group=True),
    macro('par.ratio_read1k_c64', 'par-cross.csv', {'workload': '1 KiB read c64'}, 'dist_16',
          fmt='{:.3f}'),
    macro('par.ratio48_read1k_c64', 'par-cross.csv', {'workload': '1 KiB read c64'}, 'dist_48',
          fmt='{:.3f}'),
    macro('par.dist_read1k_c16', 'par-cross.csv', {'workload': '1 KiB read c16'}, 'dist',
          fmt='{:.1f}', group=True),
    macro('par.nat16_read1k_c16', 'par-cross.csv', {'workload': '1 KiB read c16'}, 'nat16',
          fmt='{:.1f}', group=True),
    macro('par.dist_read1k_c256', 'par-cross.csv', {'workload': '1 KiB read c256'}, 'dist',
          fmt='{:.1f}', group=True),
    macro('par.nat16_read1k_c256', 'par-cross.csv', {'workload': '1 KiB read c256'}, 'nat16',
          fmt='{:.1f}', group=True),
    macro('par.ratio_read1k_c256', 'par-cross.csv', {'workload': '1 KiB read c256'}, 'dist_16',
          fmt='{:.3f}'),
    macro('par.dist_write1k_c64', 'par-cross.csv', {'workload': '1 KiB write c64'}, 'dist',
          fmt='{:.1f}', group=True),
    macro('par.nat16_write1k_c64', 'par-cross.csv', {'workload': '1 KiB write c64'}, 'nat16',
          fmt='{:.1f}', group=True),
    macro('par.ratio_write1k_c64', 'par-cross.csv', {'workload': '1 KiB write c64'}, 'dist_16',
          fmt='{:.3f}'),
    pair('par.read1k_gain_c16_c64', 'delta',
         ('par-cross.csv', {'workload': '1 KiB read c64'}, 'dist'),
         ('par-cross.csv', {'workload': '1 KiB read c16'}, 'dist'),
         scale=100, fmt='{:+.1f}'),
    pair('par.read1k_drop_c64_c256', 'delta',
         ('par-cross.csv', {'workload': '1 KiB read c256'}, 'dist'),
         ('par-cross.csv', {'workload': '1 KiB read c64'}, 'dist'),
         scale=100, fmt='{:+.1f}'),
    macro('par.read1k_p50_c16', 'par-lat-1k.csv', {'workload': 'read-c16'}, 'dist_p50',
          fmt='{:.0f}'),
    macro('par.read1k_p50_c64', 'par-lat-1k.csv', {'workload': 'read-c64'}, 'dist_p50',
          fmt='{:.0f}'),
    macro('par.read1k_p50_c256', 'par-lat-1k.csv', {'workload': 'read-c256'}, 'dist_p50',
          fmt='{:.0f}', group=True),
    macro('par.usdh_best_16', 'par-cross.csv', {'workload': '64 KiB write c64'},
          'dist_host_16', fmt='{:.3f}'),
    macro('par.usdh_best_48', 'par-cross.csv', {'workload': '64 KiB write c64'},
          'dist_usdh_48', fmt='{:.3f}'),
    macro('par.usdh_mix_48', 'par-cross.csv', {'workload': '64 KiB mix50 c16'},
          'dist_usdh_48', fmt='{:.3f}'),
    macro('par.usdh_worst_16', 'par-cross.csv', {'workload': '1 KiB read c256'},
          'dist_host_16', fmt='{:.3f}'),
    macro('par.dist_read64k_c256', 'par-cross.csv', {'workload': '64 KiB read c256'}, 'dist',
          fmt='{:.1f}', group=True),
    macro('par.nat16_read64k_c256', 'par-cross.csv', {'workload': '64 KiB read c256'}, 'nat16',
          fmt='{:.1f}', group=True),
    macro('par.ratio_read64k_c256', 'par-cross.csv', {'workload': '64 KiB read c256'}, 'dist_16',
          fmt='{:.3f}'),
    macro('par.ratio_read64k_c1', 'par-cross.csv', {'workload': '64 KiB read c1'}, 'dist_16',
          fmt='{:.3f}'),
    macro('par.ratio_read64k_c16', 'par-cross.csv', {'workload': '64 KiB read c16'}, 'dist_16',
          fmt='{:.3f}'),
    macro('par.p99_mix64k_dist', 'par-lat-64k.csv', {'workload': 'mix50-c16'}, 'dist_p99',
          fmt='{:.0f}', group=True),
    macro('par.p99_mix64k_48', 'par-lat-64k.csv', {'workload': 'mix50-c16'}, 'n48_p99',
          fmt='{:.0f}', group=True),
    macro('par.p99_over64k_dist', 'par-lat-64k.csv', {'workload': 'write-c64'}, 'dist_p99',
          fmt='{:.0f}', group=True),
    macro('par.p99_over64k_48', 'par-lat-64k.csv', {'workload': 'write-c64'}, 'n48_p99',
          fmt='{:.0f}', group=True),
    # Fill and reopen.
    macro('par.fill_dist_1k', 'par-fill.csv', {'backend': 'dist 1+5', 'size': '1 KiB'},
          'fill_entries_s', fmt='{:.1f}', group=True),
    macro('par.fill_nat16_1k', 'par-fill.csv', {'backend': 'native -16', 'size': '1 KiB'},
          'fill_entries_s', fmt='{:.1f}', group=True),
    macro('par.fill_nat48_1k', 'par-fill.csv', {'backend': 'native -48', 'size': '1 KiB'},
          'fill_entries_s', fmt='{:.1f}', group=True),
    macro('par.fill_dist_64k', 'par-fill.csv', {'backend': 'dist 1+5', 'size': '64 KiB'},
          'fill_entries_s', fmt='{:.1f}', group=True),
    macro('par.fill_nat16_64k', 'par-fill.csv', {'backend': 'native -16', 'size': '64 KiB'},
          'fill_entries_s', fmt='{:.1f}', group=True),
    macro('par.fill_nat48_64k', 'par-fill.csv', {'backend': 'native -48', 'size': '64 KiB'},
          'fill_entries_s', fmt='{:.1f}', group=True),
    pair('par.fill_ratio_1k', 'ratio',
         ('par-fill.csv', {'backend': 'native -16', 'size': '1 KiB'}, 'fill_entries_s'),
         ('par-fill.csv', {'backend': 'dist 1+5', 'size': '1 KiB'}, 'fill_entries_s'),
         fmt='{:.2f}'),
    pair('par.fill_ratio_64k', 'ratio',
         ('par-fill.csv', {'backend': 'dist 1+5', 'size': '64 KiB'}, 'fill_entries_s'),
         ('par-fill.csv', {'backend': 'native -16', 'size': '64 KiB'}, 'fill_entries_s'),
         fmt='{:.2f}'),
    macro('par.fill_seconds_dist_1k', 'par-fill.csv',
          {'backend': 'dist 1+5', 'size': '1 KiB'}, 'fill_seconds',
          fmt='{:.0f}', group=True),
    macro('par.reopen_dist_1k', 'par-reopen.csv', {'backend': 'dist 1+5', 'size': '1 KiB'},
          'case_mean', fmt='{:.2f}'),
    macro('par.reopen_nat16_1k', 'par-reopen.csv', {'backend': 'native -16', 'size': '1 KiB'},
          'case_mean', fmt='{:.2f}'),
    pair('par.reopen_ratio_1k', 'ratio',
         ('par-reopen.csv', {'backend': 'native -16', 'size': '1 KiB'}, 'case_mean'),
         ('par-reopen.csv', {'backend': 'dist 1+5', 'size': '1 KiB'}, 'case_mean'),
         fmt='{:.1f}'),
    macro('par.reopen_dist_64k', 'par-reopen.csv', {'backend': 'dist 1+5', 'size': '64 KiB'},
          'case_mean', fmt='{:.2f}'),
    macro('par.reopen_nat16_64k', 'par-reopen.csv', {'backend': 'native -16', 'size': '64 KiB'},
          'case_mean', fmt='{:.2f}'),
    pair('par.reopen_ratio_64k', 'ratio',
         ('par-reopen.csv', {'backend': 'native -16', 'size': '64 KiB'}, 'case_mean'),
         ('par-reopen.csv', {'backend': 'dist 1+5', 'size': '64 KiB'}, 'case_mean'),
         fmt='{:.1f}'),
    macro('par.reopen_max', 'par-reopen.csv', {}, 'case_max',
          agg='max', fmt='{:.2f}'),
    # Sui replay, depth 4 and 16.
    macro('par.rep_dist_k4_c8', 'par-replay.csv',
          {'backend': 'dist 1+5', 'depth': 4, 'callers': 8}, 'calls_s',
          fmt='{:.1f}', group=True),
    macro('par.rep_nat_k4_c8', 'par-replay.csv',
          {'backend': 'native -16', 'depth': 4, 'callers': 8}, 'calls_s',
          fmt='{:.1f}', group=True),
    macro('par.rep_dist_k16_c8', 'par-replay.csv',
          {'backend': 'dist 1+5', 'depth': 16, 'callers': 8}, 'calls_s',
          fmt='{:.1f}', group=True),
    macro('par.rep_nat_k16_c8', 'par-replay.csv',
          {'backend': 'native -16', 'depth': 16, 'callers': 8}, 'calls_s',
          fmt='{:.1f}', group=True),
    macro('par.rep_dist_k4_c64', 'par-replay.csv',
          {'backend': 'dist 1+5', 'depth': 4, 'callers': 64}, 'calls_s',
          fmt='{:.1f}', group=True),
    macro('par.rep_nat_k4_c64', 'par-replay.csv',
          {'backend': 'native -16', 'depth': 4, 'callers': 64}, 'calls_s',
          fmt='{:.1f}', group=True),
    macro('par.rep_dist_k16_c64', 'par-replay.csv',
          {'backend': 'dist 1+5', 'depth': 16, 'callers': 64}, 'calls_s',
          fmt='{:.1f}', group=True),
    macro('par.rep_nat_k16_c64', 'par-replay.csv',
          {'backend': 'native -16', 'depth': 16, 'callers': 64}, 'calls_s',
          fmt='{:.1f}', group=True),
    pair('par.rep_ratio_c8', 'ratio',
         ('par-replay.csv', {'backend': 'dist 1+5', 'depth': 4, 'callers': 8}, 'calls_s'),
         ('par-replay.csv', {'backend': 'native -16', 'depth': 4, 'callers': 8}, 'calls_s'),
         fmt='{:.2f}'),
    pair('par.rep_ratio_c64', 'ratio',
         ('par-replay.csv', {'backend': 'dist 1+5', 'depth': 4, 'callers': 64}, 'calls_s'),
         ('par-replay.csv', {'backend': 'native -16', 'depth': 4, 'callers': 64}, 'calls_s'),
         fmt='{:.2f}'),
    macro('par.rep_get_p50_dist', 'par-replay.csv',
          {'backend': 'dist 1+5', 'depth': 4, 'callers': 8}, 'get_p50', fmt='{:.1f}'),
    macro('par.rep_get_p50_nat', 'par-replay.csv',
          {'backend': 'native -16', 'depth': 4, 'callers': 8}, 'get_p50', fmt='{:.2f}'),
    macro('par.rep_get_p99_dist_c8', 'par-replay.csv',
          {'backend': 'dist 1+5', 'depth': 4, 'callers': 8}, 'get_p99',
          fmt='{:.1f}'),
    pair('par.rep_get_gap', 'ratio',
         ('par-replay.csv', {'backend': 'dist 1+5', 'depth': 4, 'callers': 8}, 'get_p50'),
         ('par-replay.csv', {'backend': 'native -16', 'depth': 4, 'callers': 8}, 'get_p50'),
         fmt='{:.1f}'),
    # Owner page-cache hit ratio and the block layout that sets it.
    macro('par.hit_1k', 'par-hit.csv', {'case': 'dist 1+5, 1 KiB: field'}, 'read_c64',
          fmt='{:.2f}'),
    macro('par.hit_64k', 'par-hit.csv', {'case': 'dist 1+5, 64 KiB: field'}, 'read_c64',
          fmt='{:.2f}'),
    macro('par.hit_64k_mix', 'par-hit.csv', {'case': 'dist 1+5, 64 KiB: field'}, 'mix_c16',
          fmt='{:.3f}'),
    macro('par.hit_nat48_1k_lo', 'par-hit.csv', {'case': 'native -48, 1 KiB: field'},
          'read_c1', fmt='{:.3f}'),
    macro('par.hit_nat48_1k_hi', 'par-hit.csv', {'case': 'native -48, 1 KiB: field'},
          'read_c256', fmt='{:.3f}'),
    macro('par.hit_nat48_64k', 'par-hit.csv', {'case': 'native -48, 64 KiB: field'},
          'read_c64', fmt='{:.3f}'),
    {'key': 'par.hit_nat16_64k_lo', 'file': 'par-hit.csv',
     'where': {'case': 'native -16, 64 KiB: field'},
     'cols': ['read_c16', 'read_c64', 'read_c256'], 'agg': 'min', 'fmt': '{:.3f}'},
    {'key': 'par.hit_nat16_64k_hi', 'file': 'par-hit.csv',
     'where': {'case': 'native -16, 64 KiB: field'},
     'cols': ['read_c16', 'read_c64', 'read_c256'], 'agg': 'max', 'fmt': '{:.3f}'},
    macro('par.miss_1k_c64', 'par-hit.csv', {'case': 'dist 1+5, 1 KiB: estimated miss'},
          'read_c64', fmt='{:.2f}'),
    macro('par.dev_1k_c1', 'par-hit-device.csv',
          {'case': 'dist 1+5, 1 KiB: device/requested'}, 'read_c1', fmt='{:.3f}'),
    macro('par.dev_1k_c64', 'par-hit-device.csv',
          {'case': 'dist 1+5, 1 KiB: device/requested'}, 'read_c64', fmt='{:.3f}'),
    macro('par.dev_nat16_1k_c1', 'par-hit-device.csv',
          {'case': 'native -16, 1 KiB: device/requested'}, 'read_c1', fmt='{:.2f}'),
    macro('par.block_b', 'par-footprint.csv', {}, 'block_b', fmt='{:.0f}', group=True),
    macro('par.devwrite_lo', 'par-footprint.csv', {}, 'devwrite_lo', fmt='{:.1f}'),
    macro('par.devwrite_hi', 'par-footprint.csv', {}, 'devwrite_hi', fmt='{:.1f}'),
    macro('par.values_gb', 'par-footprint.csv', {}, 'values_gb', fmt='{:.1f}'),
    macro('par.write_ratio_lo', 'par-footprint.csv', {}, 'write_ratio_lo', fmt='{:.2f}'),
    macro('par.write_ratio_hi', 'par-footprint.csv', {}, 'write_ratio_hi', fmt='{:.2f}'),
    macro('par.kib_per_value', 'par-footprint.csv', {}, 'kib_per_value', fmt='{:.1f}'),
    macro('par.ctrl_dev_gb', 'par-footprint.csv', {}, 'ctrl_dev_gb', fmt='{:.1f}'),
    macro('par.ctrl_values_gb', 'par-footprint.csv', {}, 'ctrl_values_gb', fmt='{:.1f}'),
    macro('par.ctrl_ratio', 'par-footprint.csv', {}, 'ctrl_ratio', fmt='{:.2f}'),
    macro('par.owner_cap_gb', 'par-footprint.csv', {}, 'owner_cap_gb', fmt='{:.1f}'),
    macro('par.fits_pct', 'par-footprint.csv', {}, 'fits_pct', fmt='{:.0f}'),
    macro('par.owner_total_gb', 'par-footprint.csv', {}, 'owner_total_gb', fmt='{:.1f}'),
    macro('par.cap_miss', 'par-footprint.csv', {}, 'cap_miss', fmt='{:.2f}'),
    macro('par.device_miss', 'par-footprint.csv', {}, 'device_miss', fmt='{:.2f}'),
    macro('par.values64_per_owner_gb', 'par-footprint.csv', {}, 'values64_per_owner_gb',
          fmt='{:.2f}'),
    macro('par.data64_gb', 'par-footprint.csv', {}, 'data64_gb', fmt='{:.1f}'),
    macro('par.nat16_ratio', 'par-footprint.csv', {}, 'nat16_ratio', fmt='{:.2f}'),
    macro('par.nat16_gb', 'par-footprint.csv', {}, 'nat16_gb', fmt='{:.1f}'),
    macro('par.nat48_ratio', 'par-footprint.csv', {}, 'nat48_ratio', fmt='{:.2f}'),
    macro('par.nat48_gb', 'par-footprint.csv', {}, 'nat48_gb', fmt='{:.1f}'),
    pair('par.pack_bound', 'ratio',
         ('par-cross.csv', {'workload': '64 KiB read c64'}, 'dist'),
         ('par-cross.csv', {'workload': '1 KiB read c64'}, 'dist'), fmt='{:.1f}'),
    # Repetition spread at 1 KiB read, c16 and c64.
    macro('par.spread_dist_1k_c16', 'par-spread.csv',
          {'backend': 'dist 1+5', 'point': 'c16'}, 'spread_pct', fmt='{:.2f}'),
    macro('par.spread_nat16_1k_c16', 'par-spread.csv',
          {'backend': 'native -16', 'point': 'c16'}, 'spread_pct', fmt='{:.2f}'),
    macro('par.spread_nat48_1k_c16', 'par-spread.csv',
          {'backend': 'native -48', 'point': 'c16'}, 'spread_pct', fmt='{:.2f}'),
    macro('par.spread_dist_1k_c64', 'par-spread.csv',
          {'backend': 'dist 1+5', 'point': 'c64'}, 'spread_pct', fmt='{:.2f}'),
    macro('par.spread_nat16_1k_c64', 'par-spread.csv',
          {'backend': 'native -16', 'point': 'c64'}, 'spread_pct', fmt='{:.2f}'),
    macro('par.spread_nat48_1k_c64', 'par-spread.csv',
          {'backend': 'native -48', 'point': 'c64'}, 'spread_pct', fmt='{:.2f}'),
]


files = {name: TABLES[name] for name in TABLES}


def resolve(spec):
    if 'ratio' in spec:
        num, den = spec['ratio']
        return value(files[num['file']], num) / value(files[den['file']], den)
    if 'delta' in spec:
        num, den = spec['delta']
        return value(files[num['file']], num) / value(files[den['file']], den) - 1
    if 'diff' in spec:
        pos, neg = spec['diff']
        return value(files[pos['file']], pos) - value(files[neg['file']], neg)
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
    'par.cases': '{}'.format(totals['par_cases']),
    'par.paper_rows': '{}'.format(totals['par_paper_rows']),
    'par.replay_cells': '{}'.format(totals['par_replay_cells']),
    'par.spend': '{:.2f}'.format(totals['par_spend_usd']),
    'par.campaign_spend': '{:.2f}'.format(totals['campaign_spend_usd']),
    'par.campaign_cap': '{:.0f}'.format(totals['campaign_cap_usd']),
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
    for row in body:
        out.append(row if isinstance(row, str) else ' & '.join(row) + r' \\')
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
        body.append(r'\addlinespace[2pt]')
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
        body.append(r'\addlinespace[2pt]')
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
        body.append(r'\addlinespace[2pt]')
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
        body.append([row['workload'].replace('θ', r'$\theta$'), num(row['native1k'], 0, True),
                     num(row['dist1k'], 0, True), num(row['ratio'], 2)])
table('tab-campaignb.tex',
      [r'Workload', r'Native 1 KiB ops/s', r'Distributed 1 KiB ops/s', r'Native/Dist.'],
      body, 'lrrr')

body = []
for row in TABLES['campaignb-kv.csv']:
    body.append([texlabel(row["cell"]), num(row['native_rate'], 0, True),
                 num(row['dist_rate'], 0, True), num(row['ratio'], 2)])
body.append(r'\midrule')
for row in TABLES['campaignb-memory.csv']:
    body.append([r'K3 ' + texlabel(row["cell"]), num(row['native_rate'], 0, True),
                 num(row['dist_rate'], 0, True), num(row['ratio'], 2)])
table('tab-campaignb-kv.tex',
      [r'Cell', r'Native ops/s', r'Distributed ops/s', r'Native/Dist.'], body, 'lrrr')

def pct(arm, control, digits=1):
    value_ = (float(arm) / float(control) - 1) * 100
    return ('%+.*f' % (digits, value_)) + r'\%'


def find1(table, **where):
    got = pick(table, where)
    assert len(got) == 1, (where, len(got))
    return got[0]


# GCP fixes: control against arm, rate and p50.
poll3 = TABLES['gcp-poll-3r.csv']
diag = TABLES['gcp-poll-diag1.csv']
pub = TABLES['gcp-pub.csv']
q5d = TABLES['gcp-q5b-c16.csv']
spin = TABLES['gcp-spin.csv']
body = []
for tbl, where, label, change in (
        (poll3, {'cell': 'read 1 KiB c1'}, 'read 1 KiB c1', '4 poll queues'),
        (poll3, {'cell': 'get_many-32, 64 B, c1'}, r'\texttt{get\_many}-32, 64 B, c1', '4 poll queues')):
    ctrl = find1(tbl, **where, arm='interrupt')
    arm = find1(tbl, **where, arm='live_poll_queues 2' if where['cell'] == 'read 1 KiB c1'
                else 'live_poll_queues 4')
    body.append([label, change, num(ctrl['rate_mean'], 1, True), num(arm['rate_mean'], 1, True),
                 pct(arm['rate_mean'], ctrl['rate_mean']),
                 num(ctrl['p50']), num(arm['p50'])])
for cell, label in (('read 1 KiB c16', 'read 1 KiB c16'),
                    ('put 1 KiB c16', 'put 1 KiB c16'),
                    ('get_many-32 c16', r'\texttt{get\_many}-32 c16')):
    row = find1(diag, cell=cell)
    body.append([label, '4 poll queues', num(row['int_rate'], 1, True),
                 num(row['poll_rate'], 1, True), pct(row['poll_rate'], row['int_rate']),
                 num(row['int_p50']), num(row['poll_p50'])])
row = find1(q5d, arm='serial publication')
arm = find1(q5d, arm='parallel publication')
body.append([r'put\_batch 32 c16', 'parallel publication', num(row['batches_s'], 1, True),
             num(arm['batches_s'], 1, True), pct(arm['batches_s'], row['batches_s']),
             num(row['p50']), num(arm['p50'])])
row = find1(pub, arm='serial publication')
arm = find1(pub, arm='parallel publication')
body.append(['put 1 KiB c36, 5 owners', 'parallel publication',
             num(row['rate_mean'], 1, True), num(arm['rate_mean'], 1, True),
             pct(arm['rate_mean'], row['rate_mean']), num(row['p50']), num(arm['p50'])])
row = find1(spin, arm='control (live_poll_queues 0)')
arm = find1(spin, arm='inbox_spin_us 20, ack_spin_us 0')
body.append(['put 1 KiB c16', r'\texttt{inbox\_spin\_us} 20',
             num(row['rate_mean'], 1, True), num(arm['rate_mean'], 1, True),
             pct(arm['rate_mean'], row['rate_mean']), num(row['p50']), num(arm['p50'])])
table('tab-gcp-fixes.tex',
      [r'Cell', r'Change', r'Control', r'Arm', r'$\Delta$ rate', r'Control p50',
       r'Arm p50'], body, 'llrrrrr')

# Kernel floors, r1 and r2.
floors = TABLES['gcp-floors.csv']
body = []
for pattern, mode, qd in (('read', 'interrupt', 1), ('read', 'polled', 1),
                          ('read', 'interrupt', 4), ('read', 'polled', 4),
                          ('read', 'interrupt', 16), ('read', 'polled', 16),
                          ('write', 'interrupt', 1), ('write', 'polled', 1)):
    row = find1(floors, pattern=pattern, mode=mode, qd=qd)
    body.append([pattern, 'interrupt' if mode == 'interrupt' else r'poll 4', str(qd),
                 num(row['iops_r1'], 1, True), num(row['iops_r2'], 1, True),
                 num(row['p50_r1']), num(row['p50_r2'])])
table('tab-floors.tex',
      [r'Pattern', r'Completions', r'QD', r'IOPS r1', r'IOPS r2', r'p50 r1',
       r'p50 r2'], body, 'llrrrrr')

# Parallel regime: fleet against one -16 and one -48 host.
cross = TABLES['par-cross.csv']
body = []
for work in ('1 KiB read c64', '1 KiB read c256', '1 KiB write c64', '1 KiB mix50 c16',
             '64 KiB read c64', '64 KiB read c256', '64 KiB write c64', '64 KiB mix50 c16'):
    row = find1(cross, workload=work)
    body.append([work, num(row['c'], 0), num(row['dist'], 1, True),
                 num(row['nat16'], 1, True), num(row['nat48'], 1, True),
                 num(row['dist_16'], 3), num(row['dist_48'], 3),
                 num(row['dist_host_16'], 3), num(row['dist_usdh_48'], 3)])
table('tab-parallel.tex',
      [r'Workload', r'c', r'Dist.\ ops/s', r'$-16$ ops/s', r'$-48$ ops/s',
       r'Dist./$-16$', r'Dist./$-48$', r'Per host/$-16$', r'Per USD-h/$-48$'],
      body, 'lrrrrrrrr')

# Fill and reopen.
fill = TABLES['par-fill.csv']
reopen = TABLES['par-reopen.csv']
body = []
for backend, size in (('dist 1+5', '1 KiB'), ('native -16', '1 KiB'),
                      ('native -48', '1 KiB'), ('dist 1+5', '64 KiB'),
                      ('native -16', '64 KiB'), ('native -48', '64 KiB')):
    frow = find1(fill, backend=backend, size=size)
    rrow = find1(reopen, backend=backend, size=size)
    body.append([backend, size, num(frow['fill_entries_s'], 0, True),
                 num(frow['fill_seconds'], 0, True), num(rrow['case_mean'], 2)])
table('tab-par-flow.tex',
      [r'Backend', r'Value', r'Fill entries/s', r'Fill s', r'Reopen mean s'],
      body, 'llrrr')

# Sui replay, depth 4 and 16.
replay = TABLES['par-replay.csv']
body = []
for backend, depth, callers in (('dist 1+5', 4, 8), ('dist 1+5', 4, 64),
                                ('dist 1+5', 16, 8), ('dist 1+5', 16, 64),
                                ('native -16', 4, 8), ('native -16', 4, 64),
                                ('native -16', 16, 8), ('native -16', 16, 64)):
    row = find1(replay, backend=backend, depth=depth, callers=callers)
    body.append([backend, str(depth), str(callers), num(row['calls_s'], 1, True),
                 num(row['inflight'], 2), num(row['get_p50'], 1),
                 num(row['get_p99'], 1)])
table('tab-par-replay.tex',
      [r'Backend', r'Depth', r'Callers', r'Calls/s', r'In flight', r'get p50',
       r'get p99'], body, 'lrrrrrr')

print('wrote numbers.tex, numbers-spec.json and tables')
