#!/usr/bin/env python3
"""Restart time of one validator after load, native or mixed (`--mode`).

The validator takes one load phase, then is stopped with SIGTERM (what the
harness and an operator send) and started again, then killed with SIGKILL and
started again. Both restarts recover the same history: no load runs between.
"""
from __future__ import annotations

import datetime as dt
import json
import re
import signal
import subprocess
import sys
import time

sys.dont_write_bytecode = True

import chain                           # noqa: E402  (imports run)
import run                             # noqa: E402
import plan as planning                # noqa: E402

MARKS = dict(checkpoints='Checkpoint DB using tidehunter',
             perpetual='AuthorityPerpetualTables using tidehunter',
             epoch='AuthorityEpochTables using tidehunter',
             network='anemo::network',
             consensus='Consensus store using tidehunter')
STAMP = re.compile(r'(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d+)Z')


def marks(text):
    """Seconds since the epoch of the first log line of every start mark."""
    found = {}
    for line in text.splitlines():
        stamp = STAMP.search(line)
        if not stamp:
            continue
        for name, needle in MARKS.items():
            if name not in found and needle in line:
                found[name] = dt.datetime.fromisoformat(
                    stamp.group(1)[:26]).replace(tzinfo=dt.timezone.utc).timestamp()
    return found


def root_read(path):
    return subprocess.run(list(run.ROOT_PREFIX) + ['cat', path], capture_output=True,
                          text=True, timeout=60).stdout


class Restart(chain.Chain):
    def restart(self, kind, label):
        row = self.validator()
        port = row['ports']['metrics']
        before, _ = self.checkpoint_of(port)
        if self.args.mode == 'mixed':
            ports = subprocess.run(self._root_shell_argv('ls /sys/kernel/config/nvmet/ports'),
                                   capture_output=True, text=True, timeout=60).stdout.split()
            own = [p for p in ports if run.NVMET_PORTS[0] <= int(p) < run.NVMET_PORTS[1]]
            run.log(f'{label}: own nvmet ports before the stop: {own}')
            if self.remove_port is not None:
                subprocess.run(self._root_shell_argv(
                    f'cd /sys/kernel/config/nvmet/ports/{self.remove_port} && '
                    'rm -f subsystems/* && cd .. && rmdir ' + str(self.remove_port)),
                    check=True, capture_output=True, timeout=60)
                run.log(f'{label}: removed nvmet port {self.remove_port} by hand')
        (self.run_dir / 'logs' / f'{label}-before.prom').write_text(
            run.http_get(f'http://127.0.0.1:{port}/metrics', timeout=10))
        old = self.service_for('validator-0')
        signalled = time.time()
        if kind == 'kill':
            subprocess.run(['docker', 'kill', '--signal', 'KILL', old.container],
                           check=True, capture_output=True, timeout=60)
            deadline = time.monotonic() + 60
            while old.alive() and time.monotonic() < deadline:
                time.sleep(0.05)
        record = old.stop()
        stopped = time.time()
        self.services.remove(old)
        name = f'validator-0-after-{label}'
        service = run.Service(
            'validator-0', [self.sui_node, '--config-path', row['config']],
            run=self, role='validator-0', root=self.args.root, env=row['env'],
            log_path=self.run_dir / 'logs' / f'{name}.log')
        service.start()
        started = service.started_unix_ns / 1e9
        self.services.append(service)
        self.wait_validator_open(row)
        ready = time.time()
        io = root_read(f'/proc/{service.pid}/io')
        io = {key: int(value) for key, value in
              (line.split(':') for line in io.splitlines() if ':' in line)}
        # The chain advances again only when consensus runs.
        run.wait_for(lambda: (self.checkpoint_of(port)[0] or 0) > (before or 0), 600,
                     what='first new checkpoint', interval=0.1)
        advanced = time.time()
        time.sleep(2)
        text = (self.run_dir / 'logs' / f'{name}.log').read_text(errors='replace')
        found = marks(text)
        order = sorted(found, key=found.get)
        result = dict(
            kind=kind, mode=self.args.mode, checkpoint=before,
            stop_seconds=round(stopped - signalled, 2), exit_code=record.get('exit_code'),
            ready_seconds=round(ready - started, 2),
            new_checkpoint_seconds=round(advanced - started, 2),
            log_offsets={name: round(found[name] - started, 2) for name in order},
            io=io,
            recovery=[line for line in text.splitlines()
                      if line.startswith(('RECOVERY', 'DURABLE CUT'))])
        run.log(f'restart {kind}: stop {result["stop_seconds"]}s ready '
                f'{result["ready_seconds"]}s new checkpoint '
                f'{result["new_checkpoint_seconds"]}s {result["log_offsets"]}')
        return result

    def disk_use(self):
        """Allocated bytes of every store directory and owner tree."""
        paths = [f'{self.run_dir}/data/validator-0/live/store/perpetual',
                 f'{self.run_dir}/data/validator-0/live/checkpoints',
                 f'{run.REHEARSAL_ROOT}/sui-tps/{self.run_id}']
        script = 'du -sB1 ' + ' '.join(paths) + ' 2>/dev/null; true'
        return subprocess.run(self._root_shell_argv(script), capture_output=True,
                              text=True, timeout=300).stdout

    def execute_restart(self):
        self.prepare_workdir()
        self.begin()
        self.acquire_lock()
        results = []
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
            self.measured_phase(dict(self.plan['load']['phases'][0], mix=self.args.mix), owner)
            self.sampler.stop()
            self.proc_reader.stop()
            self.proc_reader = None
            fullnode = self.service_for('fullnode')
            self.teardown_records.append(fullnode.stop())
            self.services.remove(fullnode)
            (self.run_dir / 'du.txt').write_text(self.disk_use())
            for number, kind in enumerate(self.kinds):
                results.append(self.restart(kind, f'{kind}-{number + 1}'))
        finally:
            (self.run_dir / 'restart.json').write_text(json.dumps(dict(
                results=results, errors=self.errors,
                phases=[dict(id=row['id'], client=row['client']) for row in self.records]),
                indent=2, default=str) + '\n')
            try:
                self.teardown()
            finally:
                self.release_lock()
                self.cleanup_data()


def main(argv=None):
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--kinds', default='term,kill', help='comma-separated term|kill')
    parser.add_argument('--remove-port', type=int,
                        help='remove this nvmet port by hand before the first stop')
    extra, rest = parser.parse_known_args(sys.argv[1:] if argv is None else argv)
    args = run.parse_args(['--root', '--committee-size', '1', *rest])
    # Turns an external stop into an exception so that teardown runs.
    signal.signal(signal.SIGTERM, run._terminate)
    restart = Restart(args)
    restart.kinds = extra.kinds.split(',')
    restart.remove_port = extra.remove_port
    restart.execute_restart()
    return 0


if __name__ == '__main__':
    sys.exit(main())
