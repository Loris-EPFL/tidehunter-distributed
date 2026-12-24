#!/usr/bin/env python3
"""One chain on a distributed validator, then full nodes replaying it from empty.

1. One validator (perpetual and checkpoints on owners) takes load, is stopped
   and started again in the middle, and takes load again.
2. The validator stays up as the state-sync source. Full nodes start from empty
   databases and execute the chain up to checkpoint N, native or mixed, in the
   order given by `--replays`.
3. With `--audit`, every replay runs with `--run-with-range-checkpoint N` and the
   two stores of each are hashed table by table with `sui-sharded-state-audit`.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import time

sys.dont_write_bytecode = True

import run                             # noqa: E402  (sets sys.path)
import metrics                         # noqa: E402
import plan as planning                # noqa: E402

# Replay full nodes get their own control ports, live-target ports and
# loopback aliases; the validator uses index 0.
REPLAY_INDEX_BASE = 1
REPLAY_TIMEOUT = 1800
POLL_SECONDS = 0.25


def prune_soon(text):
    """Makes a replay node prune what it has executed: one epoch is kept for
    objects (none is refused while the node serves RPC indexes), two for
    checkpoints, and the first pass comes after 10 s instead of an hour."""
    key = '  num-epochs-to-retain: '
    start = text.index(key)
    end = text.index('\n', start)
    return (text[:start] + key + '1\n  num-epochs-to-retain-for-checkpoints: 2\n'
            '  pruning-run-delay-seconds: 10' + text[end:])


def cpu_seconds(pid):
    try:
        fields = Path(f'/proc/{pid}/stat').read_text().rsplit(')', 1)[1].split()
    except (OSError, IndexError):
        return None
    return (int(fields[11]) + int(fields[12])) / os.sysconf('SC_CLK_TCK')


class Chain(run.Run):
    def validator(self):
        return self.plan['validators'][0]

    def restart_validator(self):
        row = self.validator()
        old = self.service_for('validator-0')
        self.teardown_records.append(old.stop())
        self.services.remove(old)
        service = run.Service(
            'validator-0', [self.sui_node, '--config-path', row['config']],
            run=self, role='validator-0', root=self.args.root, env=row['env'],
            log_path=self.run_dir / 'logs' / 'validator-0-restarted.log')
        started = time.monotonic()
        service.start()
        self.services.append(service)
        self.wait_validator_open(row)
        self.sampler.watch(service.pid, 'validator-0')
        run.log(f'validator restarted in {time.monotonic() - started:.0f}s')

    def checkpoint_of(self, port):
        try:
            samples = metrics.parse_text(run.http_get(
                f'http://127.0.0.1:{port}/metrics', timeout=5))
        except Exception:
            return None, None
        value = metrics.optional_scalar(samples, 'last_executed_checkpoint')
        return (None if value is None else int(value)), samples

    def replay_config(self, name, mode, index):
        """The fullnode config of one replay, with an empty database directory."""
        directory = self.run_dir / 'data' / f'replay-{name}'
        directory.mkdir(parents=True)
        source = self.run_dir / 'data/genesis/fullnode.yaml'
        db_path = directory / 'fullnode'
        path = directory / 'fullnode.yaml'
        text = planning.patch_node_config(source.read_text(), db_path=str(db_path))
        if self.args_extra.prune:
            text = prune_soon(text)
        path.write_text(text)
        live = db_path / 'live'
        owners = []
        deploy = self.run_dir / 'deploy' / f'replay-{name}'
        if mode == 'mixed':
            _, owners = self.provision_node(
                f'replay-{name}', index, deploy, str(live),
                [f'127.0.0.{120 + index}'])
            config = deploy / 'config.json'
        else:
            deploy.mkdir(parents=True)
            config = deploy / 'config.json'
            config.write_text(json.dumps(
                planning.distributed_config('native', str(live)), indent=2) + '\n')
        return dict(path=path, live=live, config=config, owners=owners,
                    directory=directory)

    def replay(self, name, mode, index, target):
        setup = self.replay_config(name, mode, index)
        port = self.plan['fullnode']['ports']['metrics']
        argv = [self.sui_node, '--config-path', setup['path']]
        if self.args_extra.audit:
            argv += ['--run-with-range-checkpoint', str(target)]
        service = run.Service(
            f'replay-{name}', argv, run=self, role=f'replay-{name}',
            root=self.args.root, env=planning.validator_env(mode, setup['config']),
            log_path=self.run_dir / 'logs' / f'replay-{name}.log')
        started = time.monotonic()
        service.start()
        self.services.append(service)
        rows = []
        text = None
        owner_cpu_start = [cpu_seconds(owner.pid) for owner in setup['owners']]
        while True:
            now = time.monotonic() - started
            checkpoint, samples = self.checkpoint_of(port)
            if checkpoint is not None:
                rows.append((now, checkpoint, cpu_seconds(service.pid)))
                if not rows or len(rows) % 4 == 0 or checkpoint >= target:
                    try:
                        text = run.http_get(f'http://127.0.0.1:{port}/metrics', timeout=5)
                    except Exception:
                        pass
                if checkpoint >= target:
                    break
            if not service.alive():
                if self.args_extra.audit:
                    break
                raise RuntimeError(f'replay-{name} exited at {checkpoint}')
            if now > REPLAY_TIMEOUT:
                raise TimeoutError(f'replay-{name}: {checkpoint}/{target}')
            time.sleep(POLL_SECONDS)
        owner_cpu_end = [cpu_seconds(owner.pid) for owner in setup['owners']]
        if self.args_extra.audit:
            # The node shuts itself down at the checkpoint bound.
            deadline = time.monotonic() + 300
            while service.alive() and time.monotonic() < deadline:
                time.sleep(0.5)
        self.teardown_records.append(service.stop())
        self.services.remove(service)
        (self.run_dir / 'logs' / f'replay-{name}.prom').write_text(text or '')
        record = dict(name=name, mode=mode, target=target, samples=rows,
                      owner_cpu_seconds=[
                          None if a is None or b is None else b - a
                          for a, b in zip(owner_cpu_start, owner_cpu_end)])
        record.update(rates(rows, target))
        (self.run_dir / f'replay-{name}.json').write_text(json.dumps(record) + '\n')
        run.log(f'replay {name}: end-to-end {record["end_to_end_per_second"]} '
                f'steady {record["steady_per_second"]} checkpoints/s '
                f'cpu {record["cpu_seconds"]}s')
        if self.args_extra.audit:
            self.audit(name, mode, setup)
        self.stop_owners(setup['owners'])
        if not self.args.keep_data:
            self.remove_paths([setup['directory']])
            guest = Path(run.REHEARSAL_ROOT) / 'sui-tps' / self.run_id / f'replay-{name}'
            self.remove_paths([guest])
        return record

    def stop_owners(self, owners):
        for owner in owners:
            self.teardown_records.append(owner.stop(stop_file=owner.stop_file))
            self.services.remove(owner)
            self.owner_services.remove(owner)

    def audit(self, name, mode, setup):
        result = {}
        for namespace in planning.REMOTE_NAMESPACES:
            path = setup['live'] / namespace
            shape = self.run_dir / 'schema' / namespace / 'shape.json'
            argv = [self.args_extra.audit_bin]
            if mode == 'mixed':
                argv += ['remote', str(path), str(shape), str(setup['config']), namespace]
            else:
                argv += ['native', str(path), str(shape)]
            rows = self.run_dir / 'rows' / name / namespace.replace('/', '-')
            rows.mkdir(parents=True)
            argv.append(f'--rows={rows}')
            command = list(run.ROOT_PREFIX) + [str(item) for item in argv]
            done = subprocess.run(command, capture_output=True, text=True, timeout=1800)
            label = namespace.replace('/', '-')
            (self.run_dir / f'audit-{name}-{label}.json').write_text(done.stdout)
            if done.returncode != 0:
                raise RuntimeError(f'audit {name} {namespace}: {done.stderr[-2000:]}')
            result[namespace] = json.loads(done.stdout)['tables']
        self.audits[name] = result

    def compare_audits(self):
        names = list(self.audits)
        first = self.audits[names[0]]
        differences = []
        for name in names[1:]:
            for namespace, tables in first.items():
                for table, row in tables.items():
                    other = self.audits[name][namespace].get(table)
                    if other != row:
                        label = namespace.replace('/', '-')
                        mine = self.row_hashes(names[0], label, table)
                        theirs = self.row_hashes(name, label, table)
                        differences.append(dict(
                            arms=[names[0], name], store=namespace, table=table,
                            first=row, second=other,
                            rows_only_in_first=len(mine - theirs),
                            rows_only_in_second=len(theirs - mine)))
                        if table == 'objects':
                            newest = self.row_hashes(names[0], label, 'objects.latest')
                            other_newest = self.row_hashes(name, label, 'objects.latest')
                            differences[-1].update(
                                latest_objects=len(newest),
                                latest_only_in_first=len(newest - other_newest),
                                latest_only_in_second=len(other_newest - newest))
        (self.run_dir / 'audit-differences.json').write_text(
            json.dumps(differences, indent=2) + '\n')
        run.log(f'audit: {len(differences)} differing tables '
                f'{[(d["arms"][1], d["table"], d["rows_only_in_first"], d["rows_only_in_second"]) for d in differences]}')
        for row in differences:
            if 'latest_objects' in row:
                run.log(f'audit objects: {row["latest_objects"]} newest rows, '
                        f'{row["latest_only_in_first"]} only in {row["arms"][0]}, '
                        f'{row["latest_only_in_second"]} only in {row["arms"][1]}')

    def row_hashes(self, name, label, table):
        data = (self.run_dir / 'rows' / name / label / f'{table}.rows').read_bytes()
        return {data[start:start + 32] for start in range(0, len(data), 32)}

    def execute_chain(self):
        self.audits = {}
        self.prepare_workdir()
        self.begin()
        self.acquire_lock()
        try:
            self.preflight_mixed()
            self.genesis()
            if self.args.mode == 'mixed':
                self.schema_pass()
                self.provision()
                self.write_fullnode_config()
            else:
                self.write_native_configs()
            self.start_nodes()
            nodes = {'validator-0': f'http://127.0.0.1:{self.validator()["ports"]["metrics"]}/metrics',
                     'fullnode': f'http://127.0.0.1:{self.plan["fullnode"]["ports"]["metrics"]}/metrics',
                     'stress': f'http://127.0.0.1:{planning.STRESS_METRICS_PORT}/metrics'}
            pids = {service.pid: service.role for service in self.services
                    if service.pid is not None and service.alive()}
            self.proc_reader = run.RootProcReader(self).start()
            self.sampler = run.Sampler(self, nodes, pids, reader=self.proc_reader).start()
            self.wait_ready()
            owner = self.gas_owner()
            # A second load target restarts the validator between the two.
            for number, phase in enumerate(self.plan['load']['phases']):
                if number:
                    self.restart_validator()
                self.measured_phase(dict(phase, mix=self.args.mix), owner)
            target, _ = self.checkpoint_of(self.validator()['ports']['metrics'])
            run.log(f'chain ends at checkpoint {target}')
            self.sampler.stop()
            self.proc_reader.stop()
            self.proc_reader = None
            fullnode = self.service_for('fullnode')
            self.teardown_records.append(fullnode.stop())
            self.services.remove(fullnode)
            replays = []
            for number, spec in enumerate(filter(None, self.args_extra.replays.split(','))):
                mode, repeat = spec.split(':')
                replays.append(self.replay(f'{mode}-{repeat}', mode,
                                           REPLAY_INDEX_BASE + number, target))
            if self.args_extra.audit and replays:
                self.compare_audits()
        except BaseException as error:
            self.errors.append(dict(stage='chain', error=repr(error)))
            raise
        finally:
            try:
                if self.sampler is not None:
                    self.sampler.stop()
                self.teardown()
            finally:
                (self.run_dir / 'chain.json').write_text(json.dumps(dict(
                    phases=[dict(id=row['id'], client=row['client']) for row in self.records],
                    errors=self.errors, teardown=self.teardown_records),
                    indent=2, default=str) + '\n')
                self.release_lock()
                self.cleanup_data()


def rates(rows, target):
    """Checkpoints per second from process start and over the middle 80 %."""
    def first_at(level):
        return next((row for row in rows if row[1] >= level), None)
    end = first_at(target) or rows[-1]
    low, high = first_at(target * 0.1), first_at(target * 0.9)
    steady = None
    if low and high and high[0] > low[0]:
        steady = round((high[1] - low[1]) / (high[0] - low[0]), 2)
    running = first_at(1)
    return dict(
        seconds=round(end[0], 2),
        end_to_end_per_second=round(end[1] / end[0], 2),
        running_per_second=(round((end[1] - running[1]) / (end[0] - running[0]), 2)
                            if running and end[0] > running[0] else None),
        steady_per_second=steady,
        cpu_seconds=end[2],
        steady_cpu_seconds_per_checkpoint=(
            round((high[2] - low[2]) / (high[1] - low[1]), 5)
            if steady and low[2] is not None and high[2] is not None else None))


def main(argv=None):
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--replays', required=True,
                        help='comma-separated mode:repeat, in run order')
    parser.add_argument('--audit', action='store_true')
    parser.add_argument('--prune', action='store_true',
                        help='replay nodes prune executed epochs from the start')
    parser.add_argument('--audit-bin')
    extra, rest = parser.parse_known_args(argv)
    args = run.parse_args(['--mode', 'mixed', '--root', '--committee-size', '1', *rest])
    # Turns an external stop into an exception so that teardown runs.
    signal.signal(signal.SIGTERM, run._terminate)
    chain = Chain(args)
    chain.args_extra = extra
    chain.execute_chain()
    return 0


if __name__ == '__main__':
    sys.exit(main())
