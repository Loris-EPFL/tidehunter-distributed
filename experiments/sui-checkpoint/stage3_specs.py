#!/usr/bin/env python3
"""Generate the stage-3 RunConfig set (campaign plan sections 0j and 9).

The sizes are the harness-admitted values closest to the study's 332 B p50
object and 8,885 B checkpoint contents: 256 B and 8,192 B. Arm A is the
distributed two-owner grid; arm B is the native single-node equal-load
reference. Every file is one `kv-research` RunConfig that another store runs by
changing only `backend`.

Cluster mode (default): every distributed cell carries the external deployment
that `prepare_external.py` produced for its acknowledgement tier
(`external_remote_config` with live NVMe-oF, plus one owner durability receipt
per owner). The control transport is the preparation's mTLS TCP; the data path
is RDMA NVMe-oF. Every distributed cell also declares the coordinator read cache
off, so the cell measures owner reads. One preparation per tier is reused by
every cell of that tier: the owner launch files, including the durability tier
and the NVMe initiator identities, are fixed in the preparation, and kv-research
verifies each owner receipt against the cell's tier.

Rehearsal mode (`--rehearsal`): every cell runs the Linux `test-utils` trusted
TCP ordinary-file fixture in one process on one host. The driver labels the
result `rehearsal`; it is not a campaign measurement.

Value cache: every cell declares its coordinator value-cache entry count in its
`case_id`/`namespace` as the trailing `-cacheN` tag and passes the same count as
`backend.options.value_cache_size`. kv-research applies it to the keyspace
configuration of both the distributed and the native backend; zero disables the
cache. The campaign runs the 70 grid cells and the native baseline with the
cache off (`-cache0`), and adds the plan's cache-on pair: S3-C1 (distributed,
C=16) and S3-C2 (native, C=8), both `-cache1000` read-only cells.

Measurement sizing (plan section 9.4): `phases.measurement_operations` is one
value per operation family (`read`, `mixed`, `write`, `get_many`, `put_batch`),
frozen from the three phase-B calibration cells. Without a frozen calibration
every family uses `MEASUREMENT_OPERATIONS`, the pre-calibration default. The
counts enter every spec, so a spec written from a different calibration is
refused instead of silently replaced.

The phase-A probe (`probe_case`) is a separate arm-B synchronous write cell. It
is not one of the 72 campaign cells; it is run once before the grid so the
watch sees the real per-write barrier rate on the store host.

Usage: `stage3_specs.py --root DIR [--rehearsal | --external TIER=DIR ...]
[--native-root DIR] [--calibration FILE] [--validate BINARY]`.
"""
import argparse
import hashlib
import json
from pathlib import Path
import re

import campaign_ledger

KEYS = 65536
SEED = 1775
BATCH = 26
SIZES = (256, 8192)
TIERS = ('native', 'synchronous')
CALLERS = (2, 4, 8, 16)
OWNERS = 2
MEASUREMENT_OPERATIONS = 200_000
WARMUP_FRACTION = 0.10
GRID_CACHE_ENTRIES = 0
REFERENCE_CACHE_ENTRIES = 1_000
CONTROL_TRANSPORT = {'kind': 'tcp'}
LIVE_TRANSPORT = 'rdma'
FAMILIES = ('read', 'mixed', 'write', 'get_many', 'put_batch')
# A grouped call is one call of this many keys (plan section 9.2). The frozen
# count is a call count, so the rate and the byte ceiling both follow the width.
KEYS_PER_CALL = {'read': 1, 'mixed': 1, 'write': 1, 'get_many': 26, 'put_batch': 26}
# Written keys per call: only these families consume the harness byte ceiling.
WRITTEN_KEYS = {'read': 0.0, 'mixed': 0.3, 'write': 1.0, 'get_many': 0.0,
                'put_batch': 26.0}
FLOOR = 20_000
GROUPED_FLOOR = 5_000
# The plan names 3,000,000 as the harness ceiling, but its own 9.1 band needs
# 40 s of a read family at about 160,000 calls/s, which is 6.4M calls: at 3M the
# read cell is a 19 s cell and invalid. The band is the plan's binding rule. An
# 8,000,000 ceiling left the B1-c8 read cell at 18.4 s when its rescale reached
# that ceiling, below the 20 s floor, so the ceiling is 10,000,000: about 23 s
# at that cell's ~435,000 calls/s. The 16 GiB byte ceiling and the 600 s cell
# bound still clip every write-side family.
CEILING = 10_000_000
MAX_BYTES = 16 << 30
WINDOW_SECONDS = 40
# Plan section 9.1: no valid cell below 20 s. Plan 9.4 step 4 corrects a cell
# above 120 s (and a cell below 20 s) once, with its own measured rate.
MIN_WINDOW_SECONDS = 20
MAX_WINDOW_SECONDS = 120
# Plan section 9.4: a 10 s calibration, not a burst. 200,000 calls reach 1.3 s
# on a read family and 6 s or more on a write family at window-2 rates, so a
# write family is measured sustained, which its 0.24 s pilot was not.
PILOT_OPERATIONS = 200_000
CALIBRATION_VALUE_SIZE = 8_192
# The binary's own wait at a measurement marker; below the engine's 300 s limit.
GATE_SECONDS = 240
PROBE_CASE = 'S3-P1-armB-c8-synchronous-probe'
PROBE_OPERATIONS = 5_000
# The engine's own cell deadline, the shutdown it allows itself and the driver's
# allowance for the copy-back, upload and owner stop after it.
DEADLINE_SECONDS = 600
SHUTDOWN_GRACE_SECONDS = campaign_ledger.SHUTDOWN_GRACE_SECONDS
CELL_TIMEOUT_GRACE_SECONDS = 120
DEFAULT_CELL_TIMEOUT = (DEADLINE_SECONDS + SHUTDOWN_GRACE_SECONDS
                        + CELL_TIMEOUT_GRACE_SECONDS)
MIXES = {
    'read': dict(read=100, put=0, delete=0, missing_read=0, get_many=0, put_batch=0),
    'mixed': dict(read=70, put=30, delete=0, missing_read=0, get_many=0, put_batch=0),
    'write': dict(read=0, put=100, delete=0, missing_read=0, get_many=0, put_batch=0),
    'get_many': dict(read=0, put=0, delete=0, missing_read=0, get_many=100, put_batch=0),
    'put_batch': dict(read=0, put=0, delete=0, missing_read=0, get_many=0, put_batch=100),
}


def declared_cache(case_id):
    """The value-cache entry count a case id states, e.g. `-cache0`."""
    match = re.search(r'-cache([0-9]+)$', case_id)
    if match is None:
        raise ValueError(f'case id does not declare a value cache: {case_id}')
    return int(match.group(1))


def operation_counts(default=MEASUREMENT_OPERATIONS, overrides=None):
    """One measurement operation count per family and tier for every family.

    A frozen calibration names a count per tier, because the Synchronous rate
    is not the Native rate; a rehearsal or pre-calibration run uses one count
    everywhere. `overrides` must be complete.
    """
    counts = {tier: {family: default for family in FAMILIES} for tier in TIERS}
    for family, count in (overrides or {}).items():
        if family not in FAMILIES:
            raise ValueError(f'unknown operation family: {family}')
        # Rehearsal runs may use small windows; the campaign floors live in
        # `calibration_counts` and in `read_calibration`.
        if type(count) is not int or not 1 <= count <= CEILING:
            raise ValueError(f'{family} measurement operations out of range: {count}')
        for tier in TIERS:
            counts[tier][family] = count
    return counts


def count_for(case, counts):
    return counts[case['tier']][case['mix']]


def operation_limit(measurement_operations):
    """`limits.max_operations` for one cell: preload, warmup and measurement.

    The engine admits `preload + warmup + measurement` (bootstrap `config.rs`),
    so the limit follows the calibrated count instead of a fixed ceiling: at the
    call ceiling it is 65,536 + 1.1 x 10,000,000 operations.
    """
    if type(measurement_operations) is not int or measurement_operations < 1:
        raise ValueError(f'measurement operations out of range: {measurement_operations}')
    warmup = int(measurement_operations * WARMUP_FRACTION)
    return KEYS + warmup + measurement_operations


def cell_timeout(path, *, grace=CELL_TIMEOUT_GRACE_SECONDS):
    """The driver's bound on one cell: its own deadline plus the grace."""
    limits = (json.loads(Path(path).read_text()).get('limits') or {})
    deadline = limits.get('deadline_seconds', DEADLINE_SECONDS)
    shutdown = limits.get('shutdown_grace_seconds', SHUTDOWN_GRACE_SECONDS)
    if type(deadline) is not int or type(shutdown) is not int:
        raise ValueError(f'spec limits are not integers: {path}')
    return deadline + shutdown + grace


def byte_cap(family, value_size=CALIBRATION_VALUE_SIZE):
    """The harness `max_bytes` ceiling as a call count; None when nothing is written."""
    written = WRITTEN_KEYS[family] * value_size
    return None if written <= 0 else int(MAX_BYTES // written)


def calibration_counts(rates):
    """Plan section 9.4: 40 s of calls per family and tier, capped.

    `rates` maps tier -> family -> calls per second, each measured by that
    family's own calibration cell at c16 in that tier. A grouped family is not
    inherited from a point family: its rate is its call rate at 26 keys per
    call, so 40 s of calls is already 40 s of 26-key work. The count is a hard
    offered-call ceiling, so it is clipped to the call ceiling and to the
    harness byte ceiling (`max_bytes` over the payload one call writes).
    """
    frozen = {}
    for tier in TIERS:
        measured = rates.get(tier) or {}
        counts = {}
        for family in FAMILIES:
            rate = measured.get(family)
            if not isinstance(rate, (int, float)) or not rate > 0:
                raise ValueError(f'{tier} {family} has no measured rate from its '
                                 'calibration cell')
            count = min(CEILING, round(WINDOW_SECONDS * rate))
            count = max(count, band_floor(rate))
            cap = byte_cap(family)
            if cap is not None:
                count = min(count, cap)
            counts[family] = count
        frozen[tier] = counts
    return frozen


def read_calibration(path):
    """The frozen per-tier family counts of one phase-B calibration file."""
    document = json.loads(Path(path).read_text())
    if document.get('schema') != 2:
        raise ValueError(f'calibration file is not schema 2: {path}')
    counts = document.get('counts')
    if not isinstance(counts, dict) or set(counts) != set(TIERS):
        raise ValueError(f'calibration file must name every tier: {path}')
    for tier, families in counts.items():
        if not isinstance(families, dict) or set(families) != set(FAMILIES):
            raise ValueError(f'calibration file must name every family: {path}')
        for family, count in families.items():
            if type(count) is not int or not 1 <= count <= CEILING:
                raise ValueError(f'{tier} {family} measurement operations '
                                 f'out of range: {count}')
    return counts


def receipt_path(root, tier, partition):
    """Where the driver copies the owner-published durability receipt."""
    return (Path(root) / 'stage3' / 'owner-durability' / tier /
            f'node-{partition}.durability.json')


def window_in_band(window):
    """Plan section 9.1: no valid cell below 20 s; 9.4 corrects above 120 s."""
    return window is not None and MIN_WINDOW_SECONDS <= window <= MAX_WINDOW_SECONDS


def band_floor(rate):
    """The plan's 20,000 floor, kept only while its own window stays in band.

    Plan 9.1 bounds a valid cell at 120 s, so a floor that would push a slow
    family past it is lowered to 40 s of calls; the deviation travels in the
    calibration and cell records as 'floor lowered to keep the plan 9.1 band'.
    """
    return FLOOR if FLOOR / rate <= MAX_WINDOW_SECONDS else round(WINDOW_SECONDS * rate)


def family_of(document):
    """The family whose mix the spec's workload names."""
    mix = (document.get('workload') or {}).get('mix')
    for family, declared in MIXES.items():
        if declared == mix:
            return family
    raise ValueError(f'spec workload mix names no stage-3 family: {mix}')


def rescale_count(count, window, family, value_size):
    """Plan 9.4 step 4: 40 s of the cell's own measured rate, bounded.

    The corrected count is still clipped to the floor, the call ceiling, the
    harness byte ceiling and the cell deadline: a rescale can never buy a cell
    more than the floor or the caps allow.
    """
    rate = count / window
    scaled = min(CEILING, round(WINDOW_SECONDS * rate))
    scaled = max(scaled, band_floor(rate))
    cap = byte_cap(family, value_size)
    if cap is not None:
        scaled = min(scaled, cap)
    return min(scaled, round(rate * DEADLINE_SECONDS))


def rescale_for(cell, window):
    """The one rescale plan 9.4 allows a cell whose window left the band.

    Returns None when the window is in band. A bounded count that cannot move
    (floor or a cap already binds the original count) returns a record with
    `rerun=False`: the measured window stays with its reason, because a second
    identical run measures the same cell. The rescaled spec is written beside
    the frozen one as `<case>.rescale.json`, so the frozen spec is unchanged
    and a resume still matches the passed cell's config hash.
    """
    if not window or window <= 0 or window_in_band(window):
        return None
    source = Path(cell['path'])
    document = json.loads(source.read_text())
    count = document['phases']['measurement_operations']
    family = family_of(document)
    value_size = document['dataset']['value_size']
    scaled = rescale_count(count, window, family, value_size)
    reason = (f'window {window:.1f} s outside {MIN_WINDOW_SECONDS}-'
              f'{MAX_WINDOW_SECONDS} s at {count} calls')
    record = dict(cell=cell['id'], family=family, count=count, window=window,
                  scaled=scaled, rerun=scaled != count, source=str(source),
                  floor_lowered=scaled < FLOOR)
    if scaled < FLOOR:
        record['floor_reason'] = 'floor lowered to keep the plan 9.1 band'
    if scaled == count:
        record['reason'] = (reason + '; the bounded count cannot move, so the cell '
                            'cannot reach the band and is invalid')
        record['path'] = str(source)
        return record
    target = source.with_name(f'{source.stem}.rescale.json')
    rescaled = json.loads(json.dumps(document))
    rescaled['phases']['measurement_operations'] = scaled
    rescaled['phases']['warmup_operations'] = int(scaled * WARMUP_FRACTION)
    rescaled['limits']['max_operations'] = operation_limit(scaled)
    target.write_text(json.dumps(rescaled, indent=2, sort_keys=True) + '\n')
    record.update(path=str(target),
                  reason=f'{reason}; rescaled once to {scaled} calls')
    return record


def load_external(directory, *, tier, database=None):
    """One `prepare_external.py` output, checked against the stage-3 shape."""
    directory = Path(directory)
    manifest_path = directory / 'external-manifest.json'
    config_path = directory / 'config.json'
    if not manifest_path.is_file() or not config_path.is_file():
        raise ValueError(
            f'external preparation lacks config.json/external-manifest.json: {directory}')
    manifest = json.loads(manifest_path.read_text())
    config = json.loads(config_path.read_text())
    if manifest.get('schema') != 1 or manifest.get('protocol') != 9:
        raise ValueError(f'external preparation protocol differs: {directory}')
    if manifest.get('owners') != OWNERS:
        raise ValueError(f'external preparation needs exactly {OWNERS} owners: {directory}')
    if manifest.get('transport') != CONTROL_TRANSPORT:
        raise ValueError(
            f'external preparation control transport must be mTLS TCP: {directory}')
    if manifest.get('live_transport') != LIVE_TRANSPORT:
        raise ValueError(f'external preparation must use the {LIVE_TRANSPORT} data path')
    if manifest.get('durability_tier') != tier:
        raise ValueError(f'external preparation tier {manifest.get("durability_tier")!r} '
                         f'is not {tier!r}: {directory}')
    databases = config.get('databases') or {}
    name = database if database is not None else next(iter(databases), None)
    if name not in databases:
        raise ValueError(f'external preparation has no database {name!r}; '
                         f'it has {sorted(databases)}')
    document = databases[name]
    partitions = sorted(document.get('storage', {}).get('partitions') or [])
    endpoints = sorted((endpoint.get('partition'), endpoint.get('address') or '')
                       for endpoint in document.get('endpoints') or [])
    if (partitions != list(range(OWNERS))
            or [partition for partition, _ in endpoints] != list(range(OWNERS))
            or any(not address for _, address in endpoints)
            or len({address for _, address in endpoints}) != OWNERS):
        raise ValueError('external database must name one distinct endpoint per owner partition')
    if document.get('tls', {}).get('transport') != CONTROL_TRANSPORT:
        raise ValueError('external database must use the mTLS TCP control transport')
    if document.get('live_nvme', {}).get('leased_durability') != tier:
        raise ValueError('external database durability tier differs from its preparation')
    if document.get('read_cache_bytes') != 0:
        raise ValueError('external database must be prepared with the coordinator read cache off')
    hosts = manifest.get('hosts') or []
    if [record.get('partition') for record in hosts] != list(range(OWNERS)):
        raise ValueError('external manifest must list one record per owner partition')
    for record in hosts:
        if (len(record.get('commands') or []) != len(databases)
                or len(record.get('ready_files') or []) != len(databases)):
            raise ValueError('external manifest commands/ready files do not cover every database')
        # `prepare_external.py` records the absolute archive path of the host
        # that ran it. A staged preparation carries the same archive beside the
        # manifest, so resolve it inside this directory and keep the digest.
        archive_name = Path(str(record.get('archive') or '')).name
        archive = directory / archive_name
        if (not archive_name or not archive.is_file()
                or hashlib.sha256(archive.read_bytes()).hexdigest()
                != record.get('archive_sha256')):
            raise ValueError(f'external manifest archive is missing or differs: {archive}')
        record['archive'] = str(archive)
    return dict(tier=tier, directory=directory, manifest=manifest, config=config,
                database=name, index=list(databases).index(name), document=document)


def external_map(items, *, database=None):
    """Load one preparation per acknowledgement tier: `{tier: preparation}`."""
    preparations = {}
    for tier, directory in items:
        if tier not in TIERS:
            raise ValueError(f'unknown acknowledgement tier: {tier}')
        if tier in preparations:
            raise ValueError(f'duplicate external preparation for tier {tier}')
        preparations[tier] = load_external(directory, tier=tier, database=database)
    missing = [tier for tier in TIERS if tier not in preparations]
    if missing:
        raise ValueError('one external preparation per tier is required; missing '
                         + ', '.join(missing))
    return preparations


def _cells(arm, family, mix, size, distribution, tiers, callers, *, batch=None,
           cache=GRID_CACHE_ENTRIES, reference=False):
    suffix = '' if family in ('A1', 'A2', 'A3', 'A7', 'A8', 'B1', 'B2',
                              'C1', 'C2') else '-' + mix
    for tier in tiers:
        for concurrency in callers:
            case = f'S3-{family}{suffix}-c{concurrency}-{tier}-cache{cache}'
            yield dict(case_id=case, arm=arm, mix=mix, size=size,
                       distribution=distribution, tier=tier,
                       concurrency=concurrency, batch=batch, cache=cache,
                       reference=reference)


def cells():
    """The 72 campaign cells: the 70-cell grid at cache 0 plus the plan's C pair.

    Plan section 9.3 keeps the total at 72 with S3-C1 (distributed arm A, C=16,
    value cache 1,000) and S3-C2 (native arm B, C=8, value cache 1,000): 55
    arm-A and 17 arm-B cells.
    """
    rows = []
    for family, mix in (('A1', 'read'), ('A2', 'mixed'), ('A3', 'write')):
        rows += list(_cells('A', family, mix, 8192, 'uniform', TIERS, CALLERS))
    for family, mix in (('A4', 'read'), ('A4', 'mixed'), ('A4', 'write')):
        rows += list(_cells('A', family, mix, 256, 'uniform', TIERS, (16,)))
    for family, mix in (('A5', 'read'), ('A5', 'mixed'), ('A5', 'write')):
        rows += list(_cells('A', family, mix, 8192, 'zipf', TIERS, (16,)))
    for family, mix in (('A6', 'read'), ('A6', 'mixed'), ('A6', 'write')):
        rows += list(_cells('A', family, mix, 256, 'zipf', TIERS, (16,)))
    for concurrency in (4, 16):
        rows += list(_cells('A', 'A7', 'get_many', 8192, 'uniform', TIERS,
                            (concurrency,), batch=BATCH))
        rows += list(_cells('A', 'A8', 'put_batch', 8192, 'uniform', TIERS,
                            (concurrency,), batch=BATCH))
    for family, mix in (('A9', 'get_many'), ('A9', 'put_batch')):
        rows += list(_cells('A', family, mix, 8192, 'zipf', TIERS, (16,), batch=BATCH))
    for family, mix in (('B1', 'read'), ('B2', 'write')):
        for tier in TIERS:
            for callers in (1, 2, 4, 8):
                rows.append(dict(case_id=f'S3-{family}-c{callers}-{tier}-cache0',
                                 arm='B', mix=mix, size=8192, distribution='uniform',
                                 tier=tier, concurrency=callers, batch=None,
                                 cache=GRID_CACHE_ENTRIES, reference=False))
    rows += list(_cells('A', 'C1', 'read', 8192, 'uniform', ('native',), (16,),
                        cache=REFERENCE_CACHE_ENTRIES, reference=True))
    rows.append(dict(case_id='S3-C2-c8-native-cache1000', arm='B', mix='read',
                     size=8192, distribution='uniform', tier='native',
                     concurrency=8, batch=None, cache=REFERENCE_CACHE_ENTRIES,
                     reference=True))
    return rows


def probe_case():
    """The phase-A arm-B synchronous write probe: one full preload, 5,000 calls."""
    return dict(case_id=PROBE_CASE, arm='B', mix='write', size=8192,
                distribution='uniform', tier='synchronous', concurrency=8,
                batch=None, cache=GRID_CACHE_ENTRIES, reference=False, probe=True)


def store_root(case, root, native_root=None):
    """The absolute root of the host that runs the cell's store."""
    if native_root is not None and case['arm'] == 'B':
        return Path(native_root)
    return Path(root)


def backend(case, root, *, native_root=None, external=None):
    store = store_root(case, root, native_root)
    directory = store / 'stage3' / 'db' / case['case_id']
    if case['arm'] == 'B':
        return dict(kind='native', options=dict(
            path=str(directory / 'native'),
            value_cache_size=case['cache'],
            durability='value_wal_barrier' if case['tier'] == 'synchronous'
            else 'page_cache'))
    if external is None:
        return dict(kind='tidehunter', options=dict(
            transport=dict(kind='tcp-trusted'),
            path=str(directory / 'coordinator'),
            evidence=str(directory / 'evidence'),
            owners=OWNERS, key_count=KEYS, durability_tier=case['tier'],
            value_cache_size=case['cache'],
            local_geometry=dict(fragment_bytes=4 << 20, wal_file_bytes=64 << 20),
            index=dict(frag_size=8 << 20, wal_file_size=32 << 20)))
    prepared = external[case['tier']]
    return dict(kind='tidehunter', options=dict(
        transport=dict(CONTROL_TRANSPORT),
        path=str(directory / 'coordinator'),
        evidence=str(directory / 'evidence'),
        owners=OWNERS, key_count=KEYS, durability_tier=case['tier'],
        value_cache_size=case['cache'],
        coordinator_read_cache_bytes=0,
        external_remote_config=prepared['document'],
        external_owner_durability_receipts=[
            str(receipt_path(root, case['tier'], partition))
            for partition in range(OWNERS)]))


def measurement_gates(case, root, *, native_root=None):
    """The two marker pairs the binary and the driver handshake on.

    The markers live on the host that runs the cell's binary: the coordinator
    for arm A, the native store host for arm B. The driver creates the
    directory, clears a previous attempt's markers and writes each release.
    """
    directory = store_root(case, root, native_root) / 'stage3' / 'gate' / case['case_id']
    def gate(name):
        return dict(ready_file=str(directory / f'{name}.ready'),
                    release_file=str(directory / f'{name}.release'),
                    timeout_seconds=GATE_SECONDS)
    return gate('measurement'), gate('measurement-complete')


def run_config(case, root, *, native_root=None, external=None,
               measurement_operations=MEASUREMENT_OPERATIONS, gated=True):
    """One kv-research spec for a stage-3 case.

    `gated=False` omits the measurement handshake for a caller that runs the
    binary with no driver to write the releases.
    """
    distribution = ('uniform' if case['distribution'] == 'uniform'
                    else dict(zipf=dict(exponent=1.0)))
    workload = dict(kind='synthetic', distribution=distribution,
                    mix=MIXES[case['mix']], batch_size=case['batch'] or BATCH,
                    put_key_policy='overwrite')
    gates = {}
    if gated:
        begin_gate, completion_gate = measurement_gates(case, root,
                                                        native_root=native_root)
        gates = dict(measurement_gate=begin_gate,
                     measurement_completion_gate=completion_gate)
    return dict(
        schema_version=1, case_id=case['case_id'],
        backend=backend(case, root, native_root=native_root, external=external),
        seed=SEED, namespace=f'stage3-{case["case_id"]}',
        dataset=dict(keys=KEYS, value_size=case['size'], entropy=1.0),
        workload=workload,
        execution=dict(mode='closed_loop', concurrency=case['concurrency'],
                       queue_capacity=64, request_timeout_ms=30000),
        phases=dict(preload=True,
                    warmup_operations=int(measurement_operations * WARMUP_FRACTION),
                    aging_operations=0,
                    measurement_operations=measurement_operations),
        diagnostics=dict(write_profile_limit=0, read_profile_limit=0),
        qualification_only=False, source_revision=None,
        **gates,
        limits=dict(max_keys=KEYS, max_bytes=MAX_BYTES,
                    max_operations=operation_limit(measurement_operations),
                    deadline_seconds=DEADLINE_SECONDS,
                    shutdown_grace_seconds=SHUTDOWN_GRACE_SECONDS))


def write_one(path, document):
    if Path(path).exists():
        if json.loads(Path(path).read_text()) != document:
            raise ValueError('the generated spec differs from these settings; '
                             f'use a fresh root or delete {path}')
    else:
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        Path(path).write_text(json.dumps(document, indent=2, sort_keys=True) + '\n')
    return Path(path)


def write(root, measurement_operations=MEASUREMENT_OPERATIONS, *, counts=None,
          native_root=None, external=None):
    """Write every spec; a spec whose settings differ is never overwritten."""
    root = Path(root)
    if not root.is_absolute():
        raise ValueError(f'the campaign root must be absolute: {root}')
    if native_root is not None and not Path(native_root).is_absolute():
        raise ValueError(f'the native store root must be absolute: {native_root}')
    counts = operation_counts(measurement_operations) if counts is None else counts
    output = root / 'stage3' / 'spec'
    output.mkdir(parents=True, exist_ok=True)
    written = []
    for case in cells():
        written.append(write_one(
            output / f'{case["case_id"]}.json',
            run_config(case, root, native_root=native_root, external=external,
                       measurement_operations=count_for(case, counts))))
    return written


def write_probe(root, *, native_root=None, external=None):
    """Write the phase-A probe spec; it carries no calibrated count."""
    root = Path(root)
    if not root.is_absolute():
        raise ValueError(f'the campaign root must be absolute: {root}')
    case = probe_case()
    return write_one(
        root / 'stage3' / 'probe' / 'spec' / f'{case["case_id"]}.json',
        run_config(case, root, native_root=native_root, external=external,
                   measurement_operations=PROBE_OPERATIONS))


def external_items(values):
    """Parse repeated `TIER=DIR` values into `[(tier, Path)]`."""
    items = []
    for value in values:
        tier, separator, directory = value.partition('=')
        if not separator or not directory:
            raise ValueError(f'--external needs TIER=DIR, e.g. native=/path: {value}')
        items.append((tier.strip(), Path(directory)))
    return items


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, required=True,
                        help='campaign directory that owns stage3/{db,spec,out}')
    parser.add_argument('--measurement-operations', type=int, default=MEASUREMENT_OPERATIONS,
                        help='one count for every family when no calibration is given')
    parser.add_argument('--calibration', type=Path,
                        help='frozen phase-B calibration file with the family counts')
    parser.add_argument('--rehearsal', action='store_true',
                        help='emit the single-host trusted TCP ordinary-file fixture')
    parser.add_argument('--external', action='append', default=[], metavar='TIER=DIR',
                        help='prepare_external.py output per tier, repeated')
    parser.add_argument('--external-database', help='config.json database key every cell uses')
    parser.add_argument('--native-root', type=Path,
                        help='absolute store root of the owner host (arm B)')
    parser.add_argument('--validate', type=Path,
                        help='kv-research binary; validates every generated RunConfig')
    args = parser.parse_args()
    if args.rehearsal and args.external:
        raise SystemExit('--rehearsal runs the local fixture and takes no --external')
    if not args.rehearsal and not args.external:
        raise SystemExit('the cluster set needs --external TIER=DIR for both tiers; '
                         'pass --rehearsal for the labelled single-host fixture')
    external = (external_map(external_items(args.external), database=args.external_database)
                if args.external else None)
    counts = read_calibration(args.calibration) if args.calibration else None
    paths = write(args.root, args.measurement_operations, counts=counts,
                  native_root=args.native_root, external=external)
    probe = (None if args.rehearsal else
             write_probe(args.root, native_root=args.native_root, external=external))
    if args.validate:
        import subprocess
        for path in paths:
            subprocess.run([str(args.validate), '--config', str(path),
                            '--validate-config', '--output', str(args.root / 'stage3' / 'admission')],
                           check=True, stdout=subprocess.DEVNULL, timeout=60)
    print(json.dumps(dict(cells=len(paths), sizes=list(SIZES),
                          probe=str(probe) if probe else None,
                          measurement_operations=counts or args.measurement_operations,
                          mode='rehearsal' if external is None else 'cluster')))


if __name__ == '__main__':
    main()
