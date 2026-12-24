#!/usr/bin/env python3
"""Risk-ordered, resumable launch rehearsal (S1-S6, N1-N3).

Each stage records a receipt: its inputs digest and outputs. A rerun reuses a
passed stage when the inputs digest is unchanged; it never reruns a passed
stage merely because the command was repeated. Stages run in risk order and
stop at the first failure.

S1-S3 are cloud-free. N1-N3 are native stages: no nvmet, no RDMA target, no
kernel lock, so they may run alongside S4-S6. S4-S6 take the machine-wide kv
rehearsal lock and refuse a non-empty target before doing anything; they are
deliberately not executed by this task.
"""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

HERE = Path(__file__).resolve().parent
ORDER = ('S1', 'S2', 'S3', 'S4', 'S5', 'S6', 'N1', 'N2', 'N3')
KERNEL_STAGES = {'S4', 'S5', 'S6'}
PREREQUISITES = {'S2': ('S1',), 'S3': ('S1',), 'S4': ('S1', 'S3'),
                 'S5': ('S4',), 'S6': ('S5',), 'N1': ('S1',),
                 'N2': ('N1',), 'N3': ('N2',)}


class StageFailure(RuntimeError):
    def __init__(self, stage, message, detail=None):
        super().__init__(stage + ': ' + message)
        self.stage = stage
        self.message = message
        self.detail = detail or {}


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True,
                                     separators=(',', ':')).encode()).hexdigest()


def file_sha(path):
    h = hashlib.sha256()
    with Path(path).open('rb') as stream:
        for block in iter(lambda: stream.read(1 << 20), b''):
            h.update(block)
    return h.hexdigest()


class Receipts:
    def __init__(self, path):
        self.path = Path(path)
        self.value = json.loads(self.path.read_text()) if self.path.exists() else {}

    def get(self, stage):
        return self.value.get(stage)

    def passed(self, stage, inputs_digest):
        row = self.get(stage)
        return bool(row and row.get('status') == 'passed'
                    and row.get('inputs_digest') == inputs_digest)

    def record(self, stage, inputs_digest, status, outputs=None, error=None):
        self.value[stage] = {'status': status, 'inputs_digest': inputs_digest,
                             'outputs': outputs or {}, 'error': error}
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_text(json.dumps(self.value, indent=2, sort_keys=True) + '\n')

    def plan(self, stages, inputs):
        rows = []
        for stage in stages:
            current = digest(inputs(stage))
            row = self.get(stage)
            rows.append({'stage': stage,
                         'inputs_digest': current,
                         'status': row.get('status') if row else None,
                         'reuse': self.passed(stage, current),
                         'error': row.get('error') if row else None})
        return rows


def selected(args):
    start = args.from_stage
    if args.only:
        if args.only not in ORDER:
            raise StageFailure(args.only, 'unknown stage')
        return [args.only]
    begin = ORDER.index(start) if start else 0
    end = ORDER.index(args.through_stage) + 1 if getattr(args, 'through_stage', None) else len(ORDER)
    if end <= begin:
        raise StageFailure(start or ORDER[0], 'empty stage range')
    return list(ORDER[begin:end])


def run(args, *, inputs, handlers, stages=None):
    receipts = Receipts(Path(args.work) / 'stage-receipts.json')
    stages = list(stages) if stages is not None else selected(args)
    if args.dry_run:
        print(json.dumps({'stages': receipts.plan(stages, inputs)},
                         indent=2, sort_keys=True))
        return 0
    for stage in stages:
        current = digest(inputs(stage))
        if receipts.passed(stage, current) and not args.force:
            print('[' + stage + '] REUSED (inputs unchanged)', flush=True)
            continue
        missing = [name for name in PREREQUISITES.get(stage, ())
                   if not receipts.get(name) or receipts.get(name).get('status') != 'passed']
        if missing:
            receipts.record(stage, current, 'failed', error='prerequisites not passed: ' + ','.join(missing))
            print('[' + stage + '] FAILED prerequisites: ' + ','.join(missing), flush=True)
            return 1
        print('[' + stage + '] RUN', flush=True)
        try:
            outputs = handlers[stage](current)
        except StageFailure as error:
            receipts.record(stage, current, 'failed', error=error.message,
                            outputs=error.detail)
            print('[' + stage + '] FAILED ' + error.message, flush=True)
            return 1
        except Exception as error:
            receipts.record(stage, current, 'failed',
                            error=type(error).__name__ + ': ' + str(error))
            print('[' + stage + '] FAILED ' + type(error).__name__ + ': ' + str(error),
                  flush=True)
            return 1
        receipts.record(stage, current, 'passed', outputs=outputs)
        print('[' + stage + '] PASSED', flush=True)
    return 0
