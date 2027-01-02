#!/usr/bin/env python3
"""Samples the soak every SAMPLE_SECONDS, copies the storage logs to OUT and
raises alarms. A STOP alarm keeps the evidence and runs stop.sh.

Configuration: the variables of soak.env, read through common.sh.
"""
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time
import urllib.request

HERE = Path(__file__).resolve().parent

NODE_METRICS = (
    'last_executed_checkpoint', 'highest_synced_checkpoint', 'highest_verified_checkpoint',
    'checkpoint_exec_epoch', 'sui_current_protocol_version', 'sui_binary_max_protocol_version',
    'global_state_hasher_inconsistent_state',
)
# Lines of the node's and storage nodes' logs that are errors at all.
ERROR_LINE = re.compile(r'\bERROR\b|panicked')
# A wrong or missing value.
VALUE = re.compile(
    r'(?i)\bfork(ed)?\b|digest mismatch|effects mismatch|\bcrc\b|checksum|corrupt|'
    r'transaction not found|checkpoint effect not found|inconsistent state')
# An open refused because writes were lost: an operator decides.
REFUSED = re.compile(r'(?i)lost writes|lost-writes|accept_lost_writes|open (was )?refused|refused to open')
KERNEL = re.compile(r'Bad page|BUG:|Oops|general protection')
CHECKPOINTS_PER_SECOND = 4.0

STORAGE_PROBE = r'''
box=sui-soak-storage
echo "running=$(docker inspect -f '{{{{.State.Running}}}}' $box 2>/dev/null)"
docker exec $box sh -c 'grep -E "^(VmRSS|Threads):" /proc/1/status; echo "fds=$(ls /proc/1/fd | wc -l)";
  echo "stored=$(du -sb /var/lib/th-node | cut -f1)";
  echo "kernel_bad=$(dmesg | grep -cE "Bad page|BUG:|Oops|general protection")"'
echo "free=$(df -B1 --output=avail {store_dir} | tail -1)"
echo "temp=$(cat /sys/class/thermal/thermal_zone*/temp 2>/dev/null | sort -n | tail -1)"
echo "---log"
docker logs --since {since} $box 2>&1 | tail -2000
'''


def parse_metrics(text, names=NODE_METRICS):
    """The first value of each metric in `names`, labels ignored."""
    found = {}
    for line in text.splitlines():
        if not line or line[0] == '#':
            continue
        key, _, value = line.rpartition(' ')
        name = key.split('{', 1)[0]
        if name in names and name not in found:
            found[name] = float(value)
    return found


def parse_probe(text):
    """The key=value part of STORAGE_PROBE and the log lines after `---log`."""
    head, _, log = text.partition('---log\n')
    values = {}
    for line in head.splitlines():
        if line.startswith('VmRSS:'):
            values['rss_kb'] = int(line.split()[1])
        elif line.startswith('Threads:'):
            values['threads'] = int(line.split()[1])
        elif '=' in line:
            key, value = line.split('=', 1)
            values[key] = value == 'true' if key == 'running' else int(value or 0)
    return values, log.splitlines()


def log_alarms(source, lines, fault):
    alarms = []
    errors = [line for line in lines if ERROR_LINE.search(line)]
    for line in errors:
        if VALUE.search(line):
            alarms.append(('STOP', f'{source}: wrong or missing value: {line[:300]}'))
        elif REFUSED.search(line):
            alarms.append(('STOP', f'{source}: open refused: {line[:300]}'))
        elif 'panicked' in line:
            alarms.append(('WARN' if fault else 'STOP', f'{source}: panic: {line[:300]}'))
    if errors and not alarms:
        alarms.append(('WARN', f'{source}: {len(errors)} error lines, first: {errors[0][:300]}'))
    return alarms


def value_at(history, key, seconds_ago, now):
    """The value of `key` in the newest sample at least `seconds_ago` old."""
    for sample in reversed(history):
        if now - sample['time'] >= seconds_ago and sample.get(key) is not None:
            return sample[key]
    return None


def evaluate(sample, history, cfg, fault):
    """The alarms of `sample` after `history` (oldest first), as (level, text).

    `fault` is true during a kill test and 10 minutes after: a node or storage
    node that is down, and panics, are then expected and only warned.
    """
    alarms = []
    down = 'WARN' if fault else 'STOP'
    now = sample['time']
    if sample.get('global_state_hasher_inconsistent_state'):
        alarms.append(('STOP', 'node: global_state_hasher_inconsistent_state is set'))

    alarms += log_alarms('node', sample.get('node_log', []), fault)

    if not sample.get('node_running'):
        since = value_at(history, 'node_running', 600, now)
        cause = ' (killed by its memory limit)' if sample.get('node_oom') else ''
        level = down if since is False else 'WARN'
        alarms.append((level, f'node is not running{cause}'))

    executed = sample.get('last_executed_checkpoint')
    tip = sample.get('tip')
    if executed is not None and tip is not None:
        lag = (tip - executed) / CHECKPOINTS_PER_SECOND
        sample['lag_seconds'] = lag
        sample['caught_up'] = lag < 3600 or any(s.get('caught_up') for s in history)
        earlier = value_at(history, 'lag_seconds', 1800, now)
        # The first catch-up after the restore lags by design.
        if sample['caught_up'] and lag > 3600 and earlier is not None and earlier > 3600 and lag > earlier:
            alarms.append((down, f'lag {lag / 3600:.1f} h and growing for 30 min'))
    stalled = value_at(history, 'last_executed_checkpoint', 600, now)
    if executed is not None and stalled is not None and executed <= stalled:
        alarms.append(('WARN', f'no checkpoint executed for 10 min (at {executed:.0f})'))

    protocol = sample.get('public_protocol')
    if protocol is not None and protocol > cfg['max_protocol']:
        alarms.append(('WARN', f'network protocol {protocol} above the build\'s {cfg["max_protocol"]}: '
                               'the node stops at the upgrade'))
    if tip is None and value_at(history, 'tip', 600, now) is None and len(history) > 10:
        alarms.append(('WARN', 'no public tip for 10 min'))

    if sample['desktop_free_gib'] < cfg['desktop_floor_gib'] + cfg['margin_gb']:
        alarms.append(('STOP', f'desktop free {sample["desktop_free_gib"]:.0f} GiB'))
    if sample['mem_available_gib'] < cfg['mem_floor_gib']:
        alarms.append(('STOP', f'desktop memory available {sample["mem_available_gib"]:.1f} GiB'))
    if sample.get('kernel_bad', 0) > (history[0].get('kernel_bad', 0) if history else sample.get('kernel_bad', 0)):
        alarms.append(('STOP', 'desktop kernel log: new Bad page/BUG/Oops/general protection'))

    for host, store in sample.get('storage', {}).items():
        if store is None:
            alarms.append(('WARN', f'{host}: no answer'))
            continue
        before = [s['storage'][host] for s in history if s.get('storage', {}).get(host)]
        if not store.get('running'):
            alarms.append((down, f'{host}: storage node is not running'))
        if 'free' in store and store['free'] / 1e9 < cfg['spark_floor_gb'] + cfg['margin_gb']:
            alarms.append(('STOP', f'{host}: {store["free"] / 1e9:.0f} GB free'))
        if before and store.get('kernel_bad', 0) > before[0].get('kernel_bad', 0):
            alarms.append(('STOP', f'{host} kernel log: new Bad page/BUG/Oops/general protection'))
        alarms += log_alarms(host, store.get('log', []), fault)
        twelve_hours = [b for b, s in zip(before, history) if now - s['time'] >= 43200]
        if twelve_hours:
            for key in ('threads', 'fds'):
                old = twelve_hours[-1].get(key)
                if old and store.get(key, 0) > 1.5 * old:
                    alarms.append(('WARN', f'{host}: {key} {old} -> {store[key]} in 12 h'))
    return alarms


def run(argv, timeout=120, stdin=None):
    return subprocess.run(argv, capture_output=True, text=True, timeout=timeout, input=stdin)


def fault_active(out):
    if (out / 'fault').exists():
        return True
    end = out / 'fault-end'
    return end.exists() and time.time() - end.stat().st_mtime < 600


def take_sample(env, out, since, now):
    sample = {'time': now}
    inspect = run(['docker', 'inspect', '-f', '{{.State.Running}} {{.State.OOMKilled}} {{.State.Pid}} {{.Id}}',
                   'sui-soak-node'])
    running = oom = False
    if inspect.returncode == 0:
        state, oom_state, pid, ident = inspect.stdout.split()
        running, oom = state == 'true', oom_state == 'true'
        logs = run(['docker', 'logs', '--since', since, 'sui-soak-node'])
        sample['node_log'] = (logs.stdout + logs.stderr).splitlines()
        if running:
            cgroup = Path(f'/sys/fs/cgroup/system.slice/docker-{ident}.scope')
            try:
                sample['node_memory_gib'] = int((cgroup / 'memory.current').read_text()) / (1 << 30)
                status = Path(f'/proc/{pid}/status').read_text()
                sample['node_threads'] = int(re.search(r'^Threads:\s+(\d+)', status, re.M).group(1))
            except OSError:
                pass
            fds = run(['docker', 'exec', 'sui-soak-node', 'ls', f'/proc/{pid}/fd'])
            sample['node_fds'] = len(fds.stdout.split())
    sample.update(node_running=running, node_oom=oom)
    try:
        with urllib.request.urlopen('http://127.0.0.1:9184/metrics', timeout=10) as reply:
            metrics = reply.read().decode()
        sample.update(parse_metrics(metrics))
        # The engine's counters, in full, every ten samples.
        if int(now / int(env['SAMPLE_SECONDS'])) % 10 == 0:
            (out / 'engine-metrics.prom').open('a').write(
                f'# {now:.0f}\n' + ''.join(line + '\n' for line in metrics.splitlines()
                                          if 'tidehunter' in line and not line.startswith('#')))
    except OSError:
        pass
    try:
        request = urllib.request.Request(
            env['PUBLIC_GRAPHQL'], headers={'content-type': 'application/json'},
            data=json.dumps({'query': '{ checkpoint { sequenceNumber } '
                                      'protocolConfigs { protocolVersion } }'}).encode())
        with urllib.request.urlopen(request, timeout=15) as reply:
            data = json.load(reply)['data']
        sample['tip'] = data['checkpoint']['sequenceNumber']
        sample['public_protocol'] = data['protocolConfigs']['protocolVersion']
    except (OSError, KeyError, TypeError, ValueError):
        pass
    sample['desktop_free_gib'] = shutil.disk_usage(env['DB']).free / (1 << 30)
    sample['db_gib'] = int(run(['du', '-s', '--block-size=1', env['DB']], timeout=300).stdout.split()[0] or 0) / (1 << 30)
    meminfo = Path('/proc/meminfo').read_text()
    sample['mem_available_gib'] = int(re.search(r'MemAvailable:\s+(\d+)', meminfo).group(1)) / (1 << 20)
    kernel = run(['docker', 'run', '--rm', '--privileged', '--entrypoint', 'dmesg', env['NODE_IMAGE']])
    sample['kernel_bad'] = len(KERNEL.findall(kernel.stdout))

    sample['storage'] = {}
    for item in env['STORAGE'].split():
        host = item.split('=')[0]
        probe = STORAGE_PROBE.format(store_dir=env['STORE_DIR'], since=since)
        try:
            reply = run(['ssh', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=10', host, 'sh -s'],
                        stdin=probe)
            values, log = parse_probe(reply.stdout)
        except (subprocess.TimeoutExpired, ValueError):
            values, log = {}, []
        with (out / f'storage-{host}.log').open('a') as copy:
            copy.writelines(line + '\n' for line in log)
        sample['storage'][host] = dict(values, log=log) if values else None
    return sample


def main():
    shell = f'set -a; source "{HERE}/common.sh" >/dev/null; env -0'
    loaded = run(['bash', '-c', shell]).stdout
    env = dict(item.split('=', 1) for item in loaded.split('\0') if '=' in item)
    out = Path(env['OUT'])
    cfg = {
        'max_protocol': int(env['SUI_MAX_PROTOCOL']),
        'desktop_floor_gib': int(env['DESKTOP_FLOOR_GIB']),
        'spark_floor_gb': int(env['SPARK_FLOOR_GB']),
        'margin_gb': int(env['STOP_MARGIN_GB']),
        'mem_floor_gib': int(env['MEM_FLOOR_GIB']),
    }
    period = int(env['SAMPLE_SECONDS'])
    history, warned = [], {}
    since = f'{time.time() - period:.0f}'
    while True:
        started = time.time()
        next_since = f'{started:.0f}'
        sample = take_sample(env, out, since, started)
        since = next_since
        alarms = evaluate(sample, history, cfg, fault_active(out))
        with (out / 'node.log').open('a') as copy:
            copy.writelines(line + '\n' for line in sample.pop('node_log', []))
        for store in sample['storage'].values():
            if store:
                store.pop('log', None)
        with (out / 'samples.jsonl').open('a') as samples:
            samples.write(json.dumps(sample) + '\n')
        history.append(sample)
        del history[:-int(13 * 3600 / period)]

        stop = False
        for level, text in alarms:
            key = text.split(':')[0] + level + text[:40]
            # A warning repeats at most every 30 minutes.
            if level == 'WARN' and started - warned.get(key, 0) < 1800:
                continue
            warned[key] = started
            line = f'{time.strftime("%Y-%m-%dT%H:%M:%S")} {level} {text}'
            print(line, flush=True)
            with (out / 'alarms.log').open('a') as log:
                log.write(line + '\n')
            if env['ALARM_CMD']:
                run(['bash', '-c', f'{env["ALARM_CMD"]} "$1"', 'alarm', line])
            stop |= level == 'STOP'
        if stop:
            subprocess.run(['bash', '-c', f'source "{HERE}/common.sh"; collect_evidence'], check=False)
            subprocess.run([str(HERE / 'stop.sh')], env=dict(os.environ, SOAK_FROM_WATCHER='1'), check=False)
            return 1
        time.sleep(max(0, period - (time.time() - started)))


if __name__ == '__main__':
    sys.exit(main())
