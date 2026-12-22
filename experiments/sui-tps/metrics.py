#!/usr/bin/env python3
"""Metric parsing and per-phase arithmetic for the local Sui TPS harness.

The inputs are the three surfaces the run already produces:

* Prometheus text scraped from a `sui-node` (`/metrics`) - histograms, counters
  and the Mysten sliding-window gauges;
* the `stress` client's own `/metrics` and its final `Benchmark Report:`
  table, plus the `--benchmark-stats-path` JSON;
* `/proc/<pid>/{stat,status,io}` and `/sys/block/*/stat` rows that
  `experiments/sui-checkpoint/proc_sampler.py` already formats.

Everything is pure: a text in, a dictionary out.
"""
from __future__ import annotations

import json
import math
import re

INF = math.inf
# Families kept from every node scrape. The adapter prefix is the engine's own
# `tidehunter_adapter`/`tidehunter_shard_read`/`tidehunter_nvmeof_live_*` set.
NODE_FAMILIES = (
    'transaction_driver_settlement_finality_latency',
    'transaction_driver_drive_transaction_errors',
    'transaction_driver_total_transactions_submitted',
    'last_executed_checkpoint_age_ms',
    'last_executed_checkpoint_age',
    'last_executed_checkpoint',
    'last_executed_checkpoint_timestamp_ms',
    'checkpoint_exec_epoch',
    'checkpoint_exec_sync_tps',
    'checkpoint_exec_inflight',
    'checkpoint_completion_latency',
    'checkpoint_transaction_count',
    'checkpoint_contents_age_ms',
    'epoch',
    # Sui's own per-database counters (`db` label): bytes read, bytes written to
    # the WAL by payload type, and completed DB operations. These are the only
    # per-store byte counters the node exports; the Tidehunter adapter family
    # carries ops and timings, not bytes.
    'read_bytes', 'wal_written_bytes_type', 'db_op_count',
)
# Names whose `_count` suffix is part of the name, not a histogram suffix.
EXACT_FAMILIES = frozenset(('db_op_count',))
NODE_PREFIXES = ('tidehunter_',)
CLIENT_FAMILIES = (
    'latency_s', 'latency_squared_s', 'num_success', 'num_error',
    'num_expected_error', 'num_submitted', 'num_success_cmds',
    'num_in_flight', 'benchmark_duration',
)
SAMPLE = re.compile(
    r'^(?P<name>[a-zA-Z_:][a-zA-Z0-9_:]*)'
    r'(?:\{(?P<labels>.*)\})?[ \t]+(?P<value>[^ \t]+)')
LABEL = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:[^"\\]|\\.)*)"')


class Sample:
    """One text-exposition line. Tuples so samples hash into sets cheaply."""

    __slots__ = ('name', 'labels', 'value')

    def __init__(self, name, labels, value):
        self.name = name
        self.labels = tuple(sorted(labels.items()))
        self.value = value

    @property
    def label(self):
        return dict(self.labels)

    def __repr__(self):  # pragma: no cover - debugging aid
        return f'Sample({self.name!r}, {self.label!r}, {self.value!r})'


def _labels(text):
    return {key: value.replace('\\"', '"').replace('\\n', '\n')
            for key, value in LABEL.findall(text or '')}


def _number(text):
    if text == '+Inf':
        return INF
    if text == '-Inf':
        return -INF
    return float(text)


def parse_text(text):
    """Every sample of one exposition document, in file order.

    `# HELP`/`# TYPE` lines and blank lines are skipped; a malformed sample is
    an error so a truncated scrape cannot pass for a healthy one.
    """
    if not isinstance(text, str):
        raise ValueError('a Prometheus exposition must be text')
    samples = []
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith('#'):
            continue
        match = SAMPLE.match(stripped)
        if match is None:
            raise ValueError(f'unparsable exposition line: {stripped[:120]!r}')
        try:
            value = _number(match.group('value'))
        except ValueError as error:
            raise ValueError(f'unparsable value in {stripped[:120]!r}') from error
        # Prometheus exports NaN for undefined gauges; such a sample carries no
        # measurement, so it is dropped rather than propagated as a number.
        if math.isnan(value):
            continue
        samples.append(Sample(match.group('name'), _labels(match.group('labels')),
                              value))
    return samples


def families(samples):
    return {sample.name for sample in samples}


def matching(samples, name, **labels):
    """Samples of one exact family, optionally narrowed by labels."""
    result = []
    for sample in samples:
        if sample.name != name:
            continue
        if all(dict(sample.labels).get(key) == value for key, value in labels.items()):
            result.append(sample)
    return result


def scalar(samples, name, **labels):
    rows = matching(samples, name, **labels)
    if len(rows) != 1:
        raise ValueError(f'{name} must have exactly one matching sample, '
                         f'found {len(rows)}')
    return rows[0].value


def optional_scalar(samples, name, **labels):
    rows = matching(samples, name, **labels)
    return rows[0].value if len(rows) == 1 else None


def _family(name):
    for suffix in ('_bucket', '_count', '_sum'):
        if name.endswith(suffix):
            return name[:-len(suffix)]
    return name


def select(samples, *, names=NODE_FAMILIES, prefixes=NODE_PREFIXES):
    """Compact a scrape to the families a report needs, keeping labels."""
    kept = {}
    for sample in samples:
        family = (sample.name if sample.name in EXACT_FAMILIES
                  else _family(sample.name))
        if family not in names and not sample.name.startswith(prefixes):
            continue
        kept.setdefault(sample.name, []).append(
            dict(labels=dict(sample.labels), value=sample.value))
    return kept


def expand(compact):
    """Inverse of `select`: a compact dictionary back to Samples."""
    samples = []
    for name, rows in compact.items():
        for row in rows:
            samples.append(Sample(name, row['labels'], row['value']))
    return samples


# ---- histograms ----------------------------------------------------------
def histogram(samples, name, **labels):
    """Cumulative buckets, count and sum of one histogram family.

    Several label sets of the same family (one per workload or transaction
    type) are summed per bucket edge: their events are disjoint, and a report
    asks for the fleet-wide distribution.
    """
    buckets = {}
    count = 0.0
    total = 0.0
    seen = False
    for sample in samples:
        if not sample.name.startswith(name + '_'):
            continue
        row = dict(sample.labels)
        if any(row.get(key) != value for key, value in labels.items()):
            continue
        suffix = sample.name[len(name):]
        if suffix == '_bucket':
            le = row.pop('le', None)
            if le is None:
                continue
            edge = _number(le)
            buckets[edge] = buckets.get(edge, 0.0) + sample.value
            seen = True
        elif suffix == '_count':
            count += sample.value
            seen = True
        elif suffix == '_sum':
            total += sample.value
            seen = True
    if not seen:
        raise ValueError(f'{name} carries no histogram samples')
    if not buckets and count == 0.0:
        raise ValueError(f'{name} carries no histogram samples')
    ordered = sorted(buckets.items())
    if not count and ordered:
        count = ordered[-1][1]
    return dict(buckets=ordered, count=count, sum=total,
                mean=(total / count if count else None))


def histogram_delta(after, before, name, **labels):
    """Non-cumulative per-bucket counts of one phase, from two scrapes."""
    end = histogram(after, name, **labels)
    start = (histogram(before, name, **labels)
             if matching(before, name + '_count', **labels) else None)
    if start is None:
        return dict(end, delta_buckets=[(le, value) for le, value in end['buckets']],
                    delta_count=end['count'],
                    delta_sum=end['sum'], delta_mean=end['mean'])
    if [le for le, _ in end['buckets']] != [le for le, _ in start['buckets']]:
        raise ValueError(f'{name} bucket edges changed between scrapes')
    deltas = [(le, max(0.0, value - old))
              for (le, value), (_, old) in zip(end['buckets'], start['buckets'])]
    count = max(0.0, end['count'] - start['count'])
    total = (None if end['sum'] is None or start['sum'] is None
             else end['sum'] - start['sum'])
    return dict(buckets=end['buckets'], delta_buckets=deltas,
                count=end['count'], delta_count=count,
                sum=end['sum'], delta_sum=total,
                delta_mean=(total / count if total is not None and count else None))


def merge_deltas(parts):
    """Add several histogram deltas that share bucket edges."""
    parts = [part for part in parts if part and part.get('delta_count')]
    if not parts:
        return dict(delta_buckets=[], delta_count=0.0, delta_sum=0.0,
                    delta_mean=None)
    edges = [le for le, _ in parts[0]['delta_buckets']]
    counts = [0.0] * len(edges)
    total = 0.0
    for part in parts:
        if [le for le, _ in part['delta_buckets']] != edges:
            raise ValueError('histogram bucket edges differ across parts')
        for number, (_, value) in enumerate(part['delta_buckets']):
            counts[number] += value
        total += part.get('delta_sum') or 0.0
    count = counts[-1] if counts else 0.0
    return dict(delta_buckets=list(zip(edges, counts)), delta_count=count,
                delta_sum=total,
                delta_mean=(total / count if count else None))


def bucket_counts(delta_buckets):
    """Cumulative buckets -> non-cumulative `[lo, hi)` counts."""
    rows = []
    previous_le, previous_count = 0.0, 0.0
    for le, cumulative in delta_buckets:
        count = max(0.0, cumulative - previous_count)
        rows.append(dict(lo=previous_le, hi=le, count=count))
        previous_le, previous_count = le, cumulative
    return rows


def quantile(delta_buckets, q):
    """Linear interpolation inside the bucket that holds quantile `q`.

    Returns `None` when the phase observed nothing. The last bucket is open
    (`+Inf`); a quantile that falls there is reported at its lower edge and the
    caller must present it as a lower bound, which `intervals` does too.
    """
    if not 0 <= q <= 1:
        raise ValueError('quantile must be in [0, 1]')
    if not delta_buckets:
        return None
    total = delta_buckets[-1][1]
    if total <= 0:
        return None
    target = q * total
    previous_le, previous_count = 0.0, 0.0
    for le, cumulative in delta_buckets:
        if cumulative >= target and cumulative > previous_count:
            if math.isinf(le):
                return previous_le
            span = le - previous_le
            inside = (target - previous_count) / (cumulative - previous_count)
            return previous_le + span * inside
        previous_le, previous_count = le, cumulative
    return delta_buckets[-1][0]


def latency_report(delta):
    """Percentiles plus the bucket intervals of one aggregated delta."""
    buckets = delta.get('delta_buckets') or []
    rows = bucket_counts(buckets)
    count = delta.get('delta_count') or 0.0
    intervals = [dict(lo=row['lo'], hi=(None if math.isinf(row['hi']) else row['hi']),
                      count=row['count'],
                      fraction=(row['count'] / count if count else None))
                 for row in rows]
    # `open_ended` means the 99th percentile itself fell in the +Inf bucket,
    # so the reported p99 is a lower bound. A histogram always has that edge.
    total = buckets[-1][1] if buckets else 0.0
    before_last = buckets[-2][1] if len(buckets) > 1 else 0.0
    return dict(count=count, mean_seconds=delta.get('delta_mean'),
                p50=quantile(buckets, 0.5), p90=quantile(buckets, 0.9),
                p99=quantile(buckets, 0.99),
                intervals=intervals,
                open_ended=(total > 0 and before_last < 0.99 * total))


def percentile_gauges(samples, name):
    """Mysten sliding-window histogram: `{pct="500"}` gauges plus sum/count."""
    result = dict(percentiles={}, sum=optional_scalar(samples, name + '_sum'),
                  count=optional_scalar(samples, name + '_count'))
    for sample in matching(samples, name):
        pct = dict(sample.labels).get('pct')
        if pct is not None:
            result['percentiles'][pct] = sample.value
    return result


# ---- client --------------------------------------------------------------
def parse_benchmark_report(text):
    """The final `Benchmark Report:` table printed by `stress`.

    Cells are parsed by position, not by width: comfy-table pads them. A line
    that does not carry exactly the eleven cells is skipped, so the separator
    and wrapped continuation lines do not become rows.
    """
    if not isinstance(text, str):
        raise ValueError('a stress log must be text')
    start = text.rfind('Benchmark Report:')
    if start < 0:
        raise ValueError('the stress log has no Benchmark Report')
    body = text[start:].splitlines()[1:]
    rows = []
    for line in body:
        if not line.strip().startswith('|'):
            if rows:
                break
            continue
        cells = [cell.strip() for cell in line.strip().strip('|').split('|')]
        if len(cells) != 10 or cells[0] == 'duration(s)':
            continue
        try:
            rows.append(dict(
                duration_seconds=int(float(cells[0])), tps=float(cells[1]),
                cps=float(cells[2]), error_percent=float(cells[3]),
                expected_error_percent=float(cells[4]),
                latency_min_ms=float(cells[5]), latency_p50_ms=float(cells[6]),
                latency_p99_ms=float(cells[7]),
                gas_used=int(cells[8].replace(',', '')),
                gas_per_hour=int(cells[9].replace(',', ''))))
        except ValueError:
            continue
    if not rows:
        raise ValueError('the Benchmark Report carries no data row')
    return rows[-1]


def parse_stress_stats(document):
    """The `--benchmark-stats-path` JSON document."""
    if isinstance(document, str):
        document = json.loads(document)
    if not isinstance(document, dict):
        raise ValueError('benchmark statistics must be an object')
    duration = document.get('duration') or {}
    if isinstance(duration, dict):
        seconds = duration.get('secs', 0) + duration.get('nanos', 0) / 1e9
    elif isinstance(duration, (int, float)):
        seconds = float(duration)
    else:
        raise ValueError('benchmark statistics carry no duration')
    if seconds <= 0:
        raise ValueError('benchmark duration must be positive')
    success = document.get('num_success_txes')
    errors = document.get('num_error_txes')
    if type(success) is not int or type(errors) is not int:
        raise ValueError('benchmark statistics carry no transaction counts')
    total = success + errors
    return dict(duration_seconds=seconds, success_txes=success,
                error_txes=errors, total_txes=total,
                achieved_tps=success / seconds,
                throughput_fraction=None,
                error_rate=(errors / total if total else None),
                num_success_cmds=document.get('num_success_cmds'),
                total_gas_used=document.get('total_gas_used'))


def counter_rates(after, before, name, window_seconds, **labels):
    if window_seconds <= 0:
        raise ValueError('the rate window must be positive')
    rows = []
    start = {(sample.labels): sample.value
             for sample in matching(before, name, **labels)}
    for sample in matching(after, name, **labels):
        if sample.labels not in start:
            continue
        delta = max(0.0, sample.value - start[sample.labels])
        rows.append(dict(labels=dict(sample.labels), delta=delta,
                         per_second=delta / window_seconds))
    return rows


def total_counter_rate(after, before, name, window_seconds, **labels):
    return sum(row['per_second'] for row in
               counter_rates(after, before, name, window_seconds, **labels))


def gauge_values(rows, key='num_in_flight'):
    """Time-ordered gauge values collected between two snapshots."""
    values = []
    for row in rows:
        if row.get('name') != key:
            continue
        values.append(row['value'])
    return values


def mean_gauge(values):
    values = [value for value in values if value is not None]
    return (sum(values) / len(values)) if values else None


def max_gauge(values):
    values = [value for value in values if value is not None]
    return max(values) if values else None


# ---- per-phase reduction -------------------------------------------------
SETTLEMENT_LABELS = ('tx_type', 'ping')


def phase_client_metrics(start, end, *, window_seconds, target_qps):
    """Client-side rates and latency of one phase from two scrapes."""
    success = total_counter_rate(end, start, 'num_success', window_seconds)
    errors = total_counter_rate(end, start, 'num_error', window_seconds)
    submitted = total_counter_rate(end, start, 'num_submitted', window_seconds)
    try:
        delta = histogram_delta(end, start, 'latency_s')
        gap = False
    except ValueError:
        # A scrape that raced the client's exit leaves no histogram. The phase
        # keeps its zero count and is flagged instead of failing the report.
        delta = dict(delta_buckets=[], delta_count=0.0, delta_sum=None,
                     delta_mean=None)
        gap = True
    latency = latency_report(delta)
    count = delta.get('delta_count') or 0.0
    error_rate = (errors / (errors + success)) if (errors + success) else None
    return dict(
        window_seconds=window_seconds, target_qps=target_qps,
        tps=success, tps_fraction=(success / target_qps if target_qps else None),
        submitted_per_second=submitted, errors_per_second=errors,
        error_rate=error_rate, latency=latency,
        measured_count=count, scrape_gap=gap,
        mean_in_flight=None)  # filled by the sampler's gauge series


def phase_node_metrics(start, end, *, window_seconds):
    """Settlement finality, checkpoint age and adapter deltas of one phase."""
    tx_types = {}
    for sample in matching(end, 'transaction_driver_settlement_finality_latency_count'):
        tx_types[tuple(sorted(dict(sample.labels).items()))] = dict(sample.labels)
    settlement_parts = []
    for labels in tx_types.values():
        settlement_parts.append(
            histogram_delta(end, start, 'transaction_driver_settlement_finality_latency',
                            **labels))
    settlement_delta = merge_deltas(settlement_parts)
    settlement = latency_report(settlement_delta)
    submitted = total_counter_rate(
        end, start, 'transaction_driver_total_transactions_submitted', window_seconds)
    checkpoint_age = percentile_gauges(end, 'last_executed_checkpoint_age_ms')
    # Owner-side counters arrive two ways: `tidehunter_adapter` (one row per
    # namespace/stat, totals over that database's owners) and
    # `tidehunter_shard_read` (one row per namespace/partition/stat). The
    # per-namespace view sums the partitions; the raw partition rows stay for
    # the result document.
    adapter = {}
    adapter_partitions = {}
    before = {}
    for sample in start:
        if (sample.name.startswith('tidehunter_')
                or sample.name in ('read_bytes', 'wal_written_bytes_type',
                                   'db_op_count')):
            before[(sample.name, sample.labels)] = sample.value
    for sample in end:
        labels = dict(sample.labels)
        if not sample.name.startswith('tidehunter_'):
            continue
        namespace = labels.get('namespace')
        stat = labels.get('stat')
        if namespace is None or stat is None:
            continue
        delta = sample.value - before.get((sample.name, sample.labels), sample.value)
        entry = adapter.setdefault(namespace, {}).setdefault(
            stat, dict(value=0.0, delta=0.0))
        entry['value'] += sample.value
        entry['delta'] += delta
        partition = labels.get('partition')
        if partition is not None:
            adapter_partitions.setdefault(namespace, {}).setdefault(
                stat, {})[partition] = dict(value=sample.value, delta=delta)
    engine = {}
    for sample in end:
        if sample.name not in ('read_bytes', 'wal_written_bytes_type', 'db_op_count'):
            continue
        labels = dict(sample.labels)
        database = labels.get('db')
        if database is None:
            continue
        delta = sample.value - before.get((sample.name, sample.labels), sample.value)
        entry = engine.setdefault(database, dict(read_bytes=0.0, read_bytes_syscall=0.0,
                                                 wal_written_bytes=0.0, ops=0.0))
        if sample.name == 'read_bytes':
            entry['read_bytes'] += delta
            if labels.get('type') == 'syscall':
                entry['read_bytes_syscall'] += delta
        elif sample.name == 'wal_written_bytes_type':
            entry['wal_written_bytes'] += delta
        else:
            entry['ops'] += delta
    rates = {}
    for name in ('shard_wal_read_bytes', 'shard_wal_reads',
                 'shard_async_read_submissions', 'shard_read_errors'):
        total = sum(stats.get(name, {}).get('delta', 0.0)
                    for stats in adapter.values())
        rates[name + '_per_second'] = total / window_seconds
    reads = sum(entry.get('completed_reads', {}).get('delta', 0.0)
                for entry in adapter.values())
    rates['completed_reads_per_second'] = reads / window_seconds
    return dict(
        settlement=settlement, settlement_delta=settlement_delta,
        settlement_submitted_per_second=submitted,
        adapter_rates=rates, adapter_partitions=adapter_partitions,
        last_executed_checkpoint=int(optional_scalar(end, 'last_executed_checkpoint') or 0),
        last_executed_checkpoint_age_ms=checkpoint_age,
        checkpoint_exec_epoch=optional_scalar(end, 'checkpoint_exec_epoch'),
        checkpoint_exec_sync_tps=optional_scalar(end, 'checkpoint_exec_sync_tps'),
        adapter=adapter, engine=engine)


def resource_delta(rows, *, window_seconds):
    """Per-process and per-host deltas from 1 s `/proc` samples.

    `rows` carry the proc_sampler columns. A counter that went backwards is a
    restarted process and contributes zero for that interval.
    """
    if window_seconds <= 0:
        raise ValueError('the resource window must be positive')
    groups = {}
    for row in rows:
        key = (row.get('host'), row.get('role'), row.get('pid'))
        entry = groups.setdefault(key, dict(samples=0, first=None, last=None,
                                            max_rss_bytes=0, max_hwm_bytes=0))
        entry['samples'] += 1
        if entry['first'] is None:
            entry['first'] = row
        entry['last'] = row
        entry['max_rss_bytes'] = max(entry['max_rss_bytes'],
                                     row.get('rss_bytes') or 0)
        entry['max_hwm_bytes'] = max(entry['max_hwm_bytes'],
                                     row.get('hwm_bytes') or 0)
    processes = {}
    hosts = {}
    for (host, role, pid), entry in groups.items():
        first, last = entry['first'], entry['last']
        if role == 'host':
            key = host
            target = hosts.setdefault(key, dict(
                host=host, samples=0, device_read_bytes=0, device_write_bytes=0,
                swap_in=0, swap_out=0))
            target['samples'] = entry['samples']
            for name in ('device_read_bytes', 'device_write_bytes',
                         'swap_in', 'swap_out'):
                before = first.get(name) or 0
                after = last.get(name) or 0
                target[name] = max(target[name], 0) + max(0, after - before)
            continue
        cpu_before = first.get('cpu_seconds') or 0.0
        cpu_after = last.get('cpu_seconds') or 0.0
        row = dict(
            host=host, role=role, pid=pid, samples=entry['samples'],
            cpu_seconds=max(0.0, cpu_after - cpu_before),
            cpu_core_fraction=max(0.0, cpu_after - cpu_before) / window_seconds,
            rss_bytes=entry['max_rss_bytes'],
            hwm_bytes=entry['max_hwm_bytes'],
            swap_bytes=entry['last'].get('swap_bytes') or 0,
            read_bytes=max(0, (last.get('read_bytes') or 0)
                           - (first.get('read_bytes') or 0)),
            write_bytes=max(0, (last.get('write_bytes') or 0)
                            - (first.get('write_bytes') or 0)),
            # `rchar`/`wchar` count bytes the process issued to files, including
            # writes inside a preallocated WAL where `write_bytes` (block I/O)
            # does not move. Per owner that is the only byte counter a remote
            # store exposes in this build.
            rchar=max(0, (last.get('rchar') or 0) - (first.get('rchar') or 0)),
            wchar=max(0, (last.get('wchar') or 0) - (first.get('wchar') or 0)),
            exited=bool(entry['last'].get('exited')))
        processes[f'{host}/{role}/{pid}'] = row
    return dict(window_seconds=window_seconds, processes=processes, hosts=hosts)


# The local host is not the paper's 150-machine cluster: four validators, a
# fullnode, eight owners and the client share one CPU, one disk and one kernel
# page cache. A phase whose host exceeded these limits measures the laptop, not
# the placement, so the report marks it INVALID instead of publishing a rate.
HOST_LIMITS = dict(
    swap_out_sample_fraction=0.5,   # half the intervals swapped out at all
    psi_memory_some_avg10=5.0,      # percent, phase mean
    psi_cpu_some_avg10=20.0,        # percent, phase mean
    cpu_fraction=0.85,              # of every thread on the host
    mem_available_bytes=2 << 30,
)


def _psi(text):
    """`some avg10=0.00 ...` blocks of one `/proc/pressure` file."""
    result = {}
    for line in text.splitlines():
        fields = line.split()
        if not fields or fields[0] not in ('some', 'full'):
            continue
        values = {}
        for field in fields[1:]:
            key, _, value = field.partition('=')
            try:
                values[key] = float(value)
            except ValueError:
                continue
        result[fields[0]] = values
    return result


def host_saturation(samples, *, window_seconds, limits=None):
    """CPU, memory, PSI, swap, block and loopback evidence for one phase.

    `samples` are the runner's 1 s host rows: `cpu` (per-core total/idle
    ticks), `load`, `mem`, `vmstat`, `psi`, `block` (`/sys/block/*/stat`
    fields), `net` and per-container `cgroups` memory. Every counter is
    reduced to a first/last delta over the phase window; gauges (load, PSI,
    MemAvailable, cgroup memory) keep mean/min/max so a short spike cannot
    hide behind an average. A counter that went backwards is a reboot and is
    clamped to zero.
    """
    limits = dict(HOST_LIMITS if limits is None else limits)
    if window_seconds <= 0:
        raise ValueError('the host window must be positive')
    rows = [row for row in samples if row]
    if len(rows) < 2:
        return dict(samples=len(rows), window_seconds=window_seconds,
                    valid=False, reasons=['no host samples'], limits=limits)
    first, last = rows[0], rows[-1]

    cpu = {}
    for core in first.get('cpu') or {}:
        before = first['cpu'].get(core)
        after = last['cpu'].get(core)
        if not before or not after:
            continue
        total = max(0, after[0] - before[0])
        idle = max(0, after[1] - before[1])
        if total:
            cpu[core] = round(1.0 - idle / total, 6)
    cpu_total = 0.0
    if cpu:
        busy = sum(cpu.values())
        cpu_total = round(busy / len(cpu), 6)

    def gauge(name, path):
        values = []
        for row in rows:
            value = row
            for key in path:
                value = (value or {}).get(key) if isinstance(value, dict) else None
            if isinstance(value, (int, float)):
                values.append(float(value))
        return values

    def summary(values):
        if not values:
            return dict(mean=None, max=None, min=None)
        return dict(mean=round(sum(values) / len(values), 6),
                    max=round(max(values), 6), min=round(min(values), 6))

    psi = {}
    for name in ('cpu', 'memory', 'io'):
        psi[name] = {}
        for kind in ('some', 'full'):
            values = []
            for row in rows:
                block = (row.get('psi') or {}).get(name) or {}
                value = (block.get(kind) or {}).get('avg10')
                if value is not None:
                    values.append(float(value))
            psi[name][kind] = summary(values)

    swap_out = max(0, (last.get('vmstat', {}).get('pswpout', 0)
                       - first.get('vmstat', {}).get('pswpout', 0)))
    swap_in = max(0, (last.get('vmstat', {}).get('pswpin', 0)
                      - first.get('vmstat', {}).get('pswpin', 0)))
    swapped_intervals = 0
    intervals = 0
    for before, after in zip(rows, rows[1:]):
        intervals += 1
        delta = (after.get('vmstat', {}).get('pswpout', 0)
                 - before.get('vmstat', {}).get('pswpout', 0))
        if delta > 0:
            swapped_intervals += 1
    swap_out_fraction = (swapped_intervals / intervals) if intervals else 0.0

    mem_available = gauge('MemAvailable', ['mem', 'MemAvailable'])
    load1 = [row.get('load', [0.0, 0.0, 0.0])[0] for row in rows if row.get('load')]

    block = {}
    for device in (first.get('block') or {}):
        before = first['block'].get(device) or {}
        after = last['block'].get(device) or {}
        if not before or not after:
            continue
        read_ios = max(0, after.get('read_ios', 0) - before.get('read_ios', 0))
        write_ios = max(0, after.get('write_ios', 0) - before.get('write_ios', 0))
        io_ticks = max(0, after.get('io_ticks', 0) - before.get('io_ticks', 0))
        wait_ticks = max(0, after.get('wait_ticks', 0) - before.get('wait_ticks', 0))
        ops = read_ios + write_ios
        block[device] = dict(
            read_bytes_per_second=max(0, after.get('read_sectors', 0)
                                      - before.get('read_sectors', 0)) * 512
            / window_seconds,
            write_bytes_per_second=max(0, after.get('write_sectors', 0)
                                       - before.get('write_sectors', 0)) * 512
            / window_seconds,
            utilisation=round(io_ticks / (window_seconds * 1000), 6),
            await_ms=round(wait_ticks / ops, 3) if ops else None,
            operations=ops)

    loopback = None
    before_net = first.get('net') or {}
    after_net = last.get('net') or {}
    if 'lo' in before_net and 'lo' in after_net:
        loopback = dict(
            rx_bytes_per_second=max(0, after_net['lo'][0] - before_net['lo'][0])
            / window_seconds,
            tx_bytes_per_second=max(0, after_net['lo'][1] - before_net['lo'][1])
            / window_seconds)

    cgroups = {}
    for role in (rows[-1].get('cgroups') or {}):
        current = gauge(role, ['cgroups', role, 'memory_current'])
        peak = gauge(role, ['cgroups', role, 'memory_peak'])
        cgroups[role] = dict(memory_current_mean=summary(current)['mean'],
                             memory_current_max=summary(current)['max'],
                             memory_peak_max=summary(peak)['max'])

    warnings = []
    mem_min = min(mem_available) if mem_available else None
    if (swap_out_fraction > 0.0 and mem_min is not None
            and mem_min < 4 << 30):
        # Gate rule not crossed (fewer than half the intervals swapped), but a
        # near-full swap device plus <4 GiB available is not a clean phase.
        warnings.append(f'marginal (swap-out): {swapped_intervals}/{intervals} '
                        f'intervals at {swap_out / window_seconds:.0f} pages/s, '
                        f'MemAvailable min {mem_min / 2**30:.2f} GiB')
    if (psi['io']['some']['mean'] or 0) > 20.0:
        warnings.append(f"io PSI some avg10 {psi['io']['some']['mean']}%: the host "
                        'disk is shared with processes outside this run')
    reasons = []
    if swap_out_fraction >= limits['swap_out_sample_fraction']:
        reasons.append(f'sustained swap-out: {swapped_intervals}/{intervals} '
                       f'intervals, {swap_out / window_seconds:.1f} pages/s')
    if (psi['memory']['some']['mean'] or 0) > limits['psi_memory_some_avg10']:
        reasons.append(f"memory PSI some avg10 {psi['memory']['some']['mean']}%")
    if (psi['cpu']['some']['mean'] or 0) > limits['psi_cpu_some_avg10']:
        reasons.append(f"cpu PSI some avg10 {psi['cpu']['some']['mean']}%")
    if cpu_total > limits['cpu_fraction']:
        reasons.append(f'host CPU {cpu_total * 100:.1f}% of all threads')
    if mem_available and min(mem_available) < limits['mem_available_bytes']:
        reasons.append(f'MemAvailable down to {min(mem_available) / 2**30:.2f} GiB')

    return dict(
        samples=len(rows), window_seconds=window_seconds,
        cpu_per_core=cpu, cpu_fraction=cpu_total,
        load1=summary(load1),
        mem_available_bytes=summary(mem_available),
        swap_in_pages_per_second=swap_in / window_seconds,
        swap_out_pages_per_second=swap_out / window_seconds,
        swap_out_sample_fraction=round(swap_out_fraction, 6),
        psi=psi, block=block, loopback=loopback, cgroups=cgroups,
        limits=limits, reasons=reasons, warnings=warnings, valid=not reasons)
