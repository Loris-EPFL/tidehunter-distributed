#!/usr/bin/env python3
"""The campaign host executor: one GCS mailbox request per host command.

The three-host Sui campaign has no SSH path: the guests carry no external
address and IAP is not enabled, so `gcloud compute ssh` cannot reach them. This
module is the `host_exec.HostExecution` implementation the drivers inject
instead. It speaks the worker protocol that the earlier P13, P16 and Q0 fleets
already used: one immutable JSON request under
`runs/<run>/mailbox/<instance-id>/requests/<operation-id>.json`, executed at
most once by `gcp_worker.py`, answered by one immutable receipt under
`.../responses/<operation-id>.json`.

Commands run as one `/bin/sh -c` script because the drivers issue shell: archive
extraction with stdin, `setsid` process groups, `kill -TERM -<pgid>`, `/proc`
sampling and the disk collector's stdin. Bytes that do not fit a receipt travel
as bucket blobs bound to the same operation ID: `.../transfer/<id>/<op>/stdin`
is downloaded and SHA-256 verified before the command starts, and
`.../transfer/<id>/<op>/stdout` carries a stdout larger than the receipt bound.

Every wait is bounded by the fleet's own absolute deadline, a refused request
raises `MailboxRefused` instead of hanging, and a missing receipt raises
`MailboxTimeout` because the outcome is unknown. `GcloudSsh` remains only for an
explicit local rehearsal, where a reachable host exists.

The campaign orchestrator runs on the coordinator host, not on the workstation.
`manual_sui.py`, `stage3_campaign.py` and `fault_cells.py` all start their
coordinator work as a local child (`run.py`, stage-3 arm A, the fault
coordinator) because it must reach the owners; that child is correct only on
H0. `run_driver` submits the whole orchestrator as one bounded request, its
admitted script being `<package>/source/experiments/...`, and the driver builds
its executor from the guest metadata identity (`--guest-token`) so the owner
requests are written from H0. The workstation only stages files
(`stage_tree`/`send_file`) and reads the terminal receipt, so nothing depends on
a route or on the 1 MiB inline bound.
"""
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import sys
import tarfile
import tempfile
import time
import uuid

import gcp_api
import gcp_runtime
import host_exec
import manual_campaign

SHELL = '/bin/sh'
MAX_SCRIPT = 64 * 1024
MAX_BLOB = 16 * 1024 * 1024 * 1024
# One poll window; a live command may need hours, so only the run deadline ends
# the wait. Each window re-reads the receipt key and nothing else.
WAIT_SECONDS = 120
READY_SECONDS = 900
# The build bundle (1.1 GB), the fixture (752 MB) and the schema are the same
# bytes for every cell of a fleet, so they are staged under a digest-addressed
# key once per run and the guest records what it already holds.
STAGE_ROOT = '.staged'
# The pinned campaign nvmet module (experiments/nvmeof/kernel_fix.MODULE_SHA).
NVMET_FIX_MODULE_SHA256 = '5ba7b96c3b232e7fc0d1200b674d6210324d87ed406f8b51f4b323609ccc233a'


class MailboxError(host_exec.HostCommandError):
    """A mailbox operation produced no verified result."""


class MailboxTimeout(MailboxError):
    """No terminal receipt before the deadline; the command outcome is unknown."""


class MailboxRefused(MailboxError):
    """The guest refused the request before running it; nothing took effect."""


class MailboxUnknownHost(MailboxError):
    """The host is not one of this fleet's admitted guests."""


# Runs on every guest before a cell starts. The run data root must be the mount
# that gcp_worker.prepare_storage made from the guest's local NVMe SSD, not the
# boot persistent disk, and every declared campaign or guest path must resolve
# inside it. A boot disk fills after about seven Sui cells, so a cell that ran
# there did not measure local-NVMe behaviour.
DATA_ROOT_GATE = r'''set -eu
root={root}
if ! findmnt -rn -M "$root" -o SOURCE >/dev/null 2>&1; then
  echo "data root $root is not a mount point" >&2
  exit 1
fi
device=$(readlink -f "$(findmnt -rn -M "$root" -o SOURCE)")
case "$(basename "$device")" in
  nvme[0-9]*n[0-9]*) ;;
  *) echo "data root $root is on $device, not a local NVMe device" >&2; exit 1 ;;
esac
model=$(cat "/sys/block/$(basename "$device")/device/model" 2>/dev/null || true)
case "$model" in
  nvme_card|nvme_card[0-9]*|*Local*SSD*|*local*ssd*|*Titanium*|*titanium*) ;;
  *) echo "data root $root is on $device ($model), not an admitted local SSD" >&2; exit 1 ;;
esac
boot=$(readlink -f "$(findmnt -rn -o SOURCE /)")
if [ "$device" = "$boot" ]; then
  echo "data root $root is the boot disk $device" >&2
  exit 1
fi
for parent in $(lsblk -sno PATH "$boot" 2>/dev/null || true); do
  if [ "$device" = "$parent" ]; then
    echo "data root $root is the boot disk $device" >&2
    exit 1
  fi
done
set -- {paths}
for candidate in "$@"; do
  resolved=$(realpath -m -- "$candidate")
  case "$resolved" in
    "$root"|"$root"/*) ;;
    *) echo "$candidate resolves to $resolved, outside $root" >&2; exit 1 ;;
  esac
done
printf 'data_root=%s device=%s model=%s\n' "$root" "$device" "$model"
'''


def cloud_run(args):
    """True for a paid campaign, false for the free local rehearsal."""
    return (not getattr(args, 'gcloud_ssh', False)
            and gcp_api.rehearsal_endpoint() is None)


def data_root(args):
    """The campaign data root this invocation owns, named by its fleet state."""
    run_id = gcp_runtime.fleet_run_id(getattr(args, 'fleet_state', None))
    if run_id is None:
        raise SystemExit('a campaign run needs --fleet-state to name its data root')
    return gcp_runtime.run_data_root(run_id)


def admit_data_roots(args, roots):
    """Refuse a cloud run whose declared on-host data roots are elsewhere.

    A rehearsal keeps the same declaration but cannot prove the kernel mount, so
    only a paid campaign refuses here; the guest gate still checks the real
    hosts before a cell starts.
    """
    if not cloud_run(args):
        return
    run_id = gcp_runtime.fleet_run_id(args.fleet_state)
    if run_id is None:
        # The executor refuses a campaign without a fleet state before any
        # request; there is no data root to prove yet.
        return
    for label, path in roots:
        try:
            gcp_runtime.admit_data_root_path(path, run_id, label)
        except gcp_runtime.RuntimeSafetyError as exc:
            raise SystemExit(str(exc)) from None


def require_data_root(remote, run_id, paths):
    """Prove on every guest, through the mailbox, that the SSD holds the run."""
    root = gcp_runtime.run_data_root(run_id)
    script = DATA_ROOT_GATE.format(
        root=shlex.quote(str(root)),
        paths=' '.join(shlex.quote(str(path)) for path in paths))
    for host in getattr(remote, 'fleet', ()):
        code, _out, err = remote.run(host['name'], script, check=False)
        if code != 0:
            raise SystemExit(
                f'{host["name"]}: data root gate refused: '
                + err.decode('utf-8', 'replace').strip())


def upload_identical(store, key, path, sha256):
    """Upload one file and accept an existing object that holds the same bytes.

    A re-create under the same deterministic run ID publishes the same package
    again. The first attempt's object already exists, so an unconditional
    `ifGenerationMatch=0` fails 412 before any host starts; identical bytes are
    the same admitted input, not a conflict.
    """
    path = Path(path)
    try:
        return store.upload(key, path, content_type='application/octet-stream',
                            if_generation_match=0)
    except Exception as exc:
        if getattr(exc, 'status', None) != 412:
            raise
    head = store.head(key)
    if ((head.get('metadata') or {}).get('sha256') != sha256
            or int(head.get('size', -1)) != path.stat().st_size):
        raise MailboxError(f'{key}: immutable blob already holds other bytes')
    return head


def tree_digest(path):
    """One content digest of a directory tree, independent of mtimes.

    A stat-only signature would restage the same 1.85 GB after a copy; hashing
    the bytes costs a few seconds on a workstation and is the only value that
    proves the guest holds this tree.
    """
    root = Path(path)
    digest = hashlib.sha256()
    for entry in sorted(root.rglob('*'), key=lambda item: item.relative_to(root).as_posix()):
        name = entry.relative_to(root).as_posix()
        if entry.is_symlink():
            digest.update(b'L\0' + name.encode() + b'\0' + os.readlink(entry).encode() + b'\0')
        elif entry.is_dir():
            digest.update(b'D\0' + name.encode() + b'\0')
        elif entry.is_file():
            digest.update(b'F\0' + name.encode() + b'\0'
                          + str(entry.stat().st_size).encode() + b'\0')
            with entry.open('rb') as stream:
                for chunk in iter(lambda: stream.read(1024 * 1024), b''):
                    digest.update(chunk)
        else:
            raise ValueError(f'{entry}: unsupported entry in a campaign tree')
    return digest.hexdigest()


def admit_nvmet_fix(receipt):
    """The campaign package must carry the pinned nvmet kernel module.

    The guests bind the stock CIQ module otherwise, and a short `IOCB_NOWAIT`
    read on the buffered target can return `-EREMOTEIO`, so the S1-0 admission
    cells cannot pass.
    A package is either resealed with `prepare.py --nvmet-fix-prefix
    checkpoint-work/benchmark-results/pinned-artifacts/nvmet-fix` or it is not
    a campaign package.
    """
    fix = receipt.get('nvmet_fix') if isinstance(receipt, dict) else None
    module = fix.get('module_sha256') if isinstance(fix, dict) else None
    if not isinstance(module, str) or not module.startswith(NVMET_FIX_MODULE_SHA256[:16]):
        raise ValueError(
            'campaign package carries no pinned nvmet fix; reseal it with '
            'prepare.py --nvmet-fix-prefix '
            'checkpoint-work/benchmark-results/pinned-artifacts/nvmet-fix')
    return fix


def admit_package_nvmet_fix(package_dir):
    """Read one sealed receipt and require the pinned module before any host."""
    receipt = json.loads((Path(package_dir) / 'package-receipt.json').read_text())
    return admit_nvmet_fix(receipt)


def replace_object(store, key, data, *, content_type='application/json'):
    """Publish mutable state: reuse identical bytes, else replace with a CAS write.

    The run ID is deterministic, so a second create finds the previous attempt's
    `runtime.json` and per-host `gate.json`. Identical bytes are reused. A
    changed source or script replaces the object, because a fresh guest that
    reads the stale gate aborts its bootstrap and never starts a worker.
    """
    try:
        return store.put(key, data, content_type=content_type, if_generation_match=0)
    except Exception as exc:
        if getattr(exc, 'status', None) != 412:
            raise
    head = store.head(key)
    if store.get(key, generation=head['generation']) == data:
        return head
    return store.put(key, data, content_type=content_type,
                     if_generation_match=head['generation'])


def sui_spec(owners, backends):
    """The runtime specification that admits the worker for the Sui campaign.

    The Sui drivers own their cell list and transport admission; the worker only
    needs an admitted suite, owner count and backend selection.
    """
    import workflow_input
    if type(owners) is not int or not 1 <= owners <= 16:
        raise ValueError('invalid owner count')
    if (not isinstance(backends, (list, tuple)) or not backends
            or any(not isinstance(backend, str) or backend not in workflow_input.BACKENDS
                   for backend in backends)
            or len(set(backends)) != len(backends)):
        raise ValueError('invalid backend selection')
    return {'suite': 'sui', 'mode': 'sui', 'owners': owners, 'backends': list(backends)}


class MailboxExec(host_exec.HostExecution):
    """Run commands and move files on the campaign guests through the bucket."""

    def __init__(self, api, *, bucket, run_id, fleet, source_sha256, deadline_utc,
                 timeout_seconds=None, poll_seconds=1.0):
        if not isinstance(fleet, (list, tuple)) or not 2 <= len(fleet) <= 6:
            raise ValueError('invalid campaign fleet')
        self.mailbox = gcp_runtime.RemoteMailbox(api, bucket, run_id, fleet, source_sha256, deadline_utc)
        self.store = self.mailbox.store
        self.run_id = self.mailbox.run_id
        self.fleet = self.mailbox.fleet
        self.source_sha256 = self.mailbox.source_sha256
        self.deadline_utc = deadline_utc
        self.deadline = self.mailbox.deadline
        self.poll_seconds = poll_seconds
        if timeout_seconds is not None and (type(timeout_seconds) is not int or timeout_seconds < 1):
            raise ValueError('positive integer command timeout required')
        self.timeout_seconds = timeout_seconds
        self.hosts = {}
        for host in self.fleet:
            # A driver may name a host by its fleet name or by either admitted
            # NIC address: the control fabric of a verbs cell binds the RDMA
            # address, and TCP binds the default-subnet address.
            for value in (host['name'], host['internal_ip'], host['rdma_ip']):
                if value in self.hosts:
                    raise ValueError(f'ambiguous campaign host {value}')
                self.hosts[value] = host['index']
        self.operations = 0

    # ---- seam ----------------------------------------------------------
    def execute(self, host, command, *, stdin=None):
        reference = self.submit(host, command, stdin=stdin)
        return self.finish(host, reference)

    def shell(self, host, command, *, stdin=None, check=True):
        # The command is already the admitted shell script; `sh -lc` would add
        # a login profile the guest does not have.
        return self.run(host, command, stdin=stdin, check=check)

    def write_bytes(self, host, path, data):
        path = Path(path)
        return self.run(host, f'mkdir -p {shlex.quote(str(path.parent))} && '
                              f'cat > {shlex.quote(str(path))}', stdin=data)

    def put_file(self, host, path, data):
        return self.write_bytes(host, path, data)

    def get_file(self, host, path):
        return self.read_bytes(host, path)

    # ---- requests ------------------------------------------------------
    def next_operation(self):
        self.operations += 1
        return f'cmd-{self.operations:06d}-{uuid.uuid4().hex[:12]}'

    def index_of(self, host):
        if not isinstance(host, str) or host not in self.hosts:
            raise MailboxUnknownHost(f'{host}: not a guest of this campaign fleet')
        return self.hosts[host]

    def transfer_key(self, index, operation_id, leaf):
        return f'runs/{self.run_id}/transfer/{self.fleet[index]["id"]}/{operation_id}/{leaf}'

    def submit(self, host, command, *, operation_id=None, stdin=None, stdin_blob=None,
               timeout_seconds=None):
        """Publish one immutable request and return its reference.

        Every request names its stdout blob, so a chatty command (the campaign
        orchestrator, `tar -czf -`) spills to the bucket instead of failing at
        the receipt bound.
        """
        index = self.index_of(host)
        if (not isinstance(command, str) or not command or '\x00' in command
                or len(command.encode('utf-8', 'surrogatepass')) > MAX_SCRIPT):
            raise ValueError('invalid campaign command')
        if stdin is not None and stdin_blob is not None:
            raise ValueError('one command takes one stdin')
        operation_id = operation_id or self.next_operation()
        timeout = self.command_timeout(timeout_seconds)
        blob = stdin_blob
        if stdin is not None:
            data = bytes(stdin)
            if len(data) > MAX_BLOB:
                raise ValueError('command stdin exceeds the mailbox bound')
            key = self.transfer_key(index, operation_id, 'stdin')
            self.put_blob(key, data)
            blob = {'object': key, 'sha256': hashlib.sha256(data).hexdigest(), 'size': len(data)}
        if blob is not None and blob.get('object') != self.transfer_key(index, operation_id, 'stdin'):
            raise ValueError('stdin blob does not belong to this operation')
        return self.mailbox.submit(
            index, [SHELL, '-c', command], operation_id=operation_id, timeout_seconds=timeout,
            stdin=blob, stdout_object=self.transfer_key(index, operation_id, 'stdout'))

    def finish(self, host, reference):
        """Read one terminal receipt and return (exit code, stdout, stderr)."""
        receipt = self.wait(reference)
        if receipt.get('rejected'):
            raise MailboxRefused(f'{host}: {reference["operation_id"]} refused: '
                                 f'{receipt["stderr"][-2000:]}')
        return (receipt['exit_code'], self.receipt_bytes(receipt, 'stdout'),
                self.receipt_bytes(receipt, 'stderr'))

    def run_once(self, host, command, *, operation_id, stdin=None, timeout_seconds=None):
        """Run one command under a caller-chosen immutable operation ID."""
        reference = self.submit(host, command, operation_id=operation_id, stdin=stdin,
                                timeout_seconds=timeout_seconds)
        return self.finish(host, reference)

    def command_timeout(self, timeout_seconds=None):
        limit = self.timeout_seconds if timeout_seconds is None else timeout_seconds
        if limit is not None and (type(limit) is not int or limit < 1):
            raise ValueError('positive integer command timeout required')
        remaining = max(1, int(self.deadline - time.time()) - 5)
        return max(1, min(limit, remaining)) if limit is not None else remaining

    def wait(self, reference):
        host = reference['instance_id']
        while True:
            remaining = self.deadline - time.time()
            if remaining <= 0:
                raise MailboxTimeout(f'{host}: no terminal receipt for '
                                     f'{reference["operation_id"]} before the deadline')
            try:
                return self.mailbox.wait(reference, timeout_seconds=min(WAIT_SECONDS, remaining))
            except TimeoutError as exc:
                if time.time() >= self.deadline:
                    raise MailboxTimeout(
                        f'{host}: no terminal receipt for {reference["operation_id"]} '
                        'before the deadline; operation outcome unknown') from exc

    # ---- bucket blobs --------------------------------------------------
    def put_blob(self, key, data):
        try:
            return self.store.put(key, data, content_type='application/octet-stream',
                                  if_generation_match=0)
        except Exception as exc:
            if getattr(exc, 'status', None) != 412:
                raise
            existing = self.store.get(key, max_bytes=len(data))
            if existing != data:
                raise MailboxError(f'{key}: immutable blob already holds other bytes') from exc
            return self.store.head(key)

    def get_blob(self, blob):
        meta = self.store.head(blob['object'])
        data = self.store.get(blob['object'], generation=meta['generation'],
                              max_bytes=blob['size'])
        if len(data) != blob['size'] or hashlib.sha256(data).hexdigest() != blob['sha256']:
            raise MailboxError(f'{blob["object"]}: blob differs from its receipt digest')
        return data

    def receipt_bytes(self, receipt, field):
        blob = receipt.get(field + '_object')
        if blob is None:
            return receipt[field].encode()
        if (not isinstance(blob, dict) or set(blob) != {'object', 'sha256', 'size'}
                or not isinstance(blob['sha256'], str)
                or re.fullmatch(r'[0-9a-f]{64}', blob['sha256']) is None
                or type(blob['size']) is not int or not 0 <= blob['size'] <= MAX_BLOB):
            raise MailboxError(f'{field}: invalid receipt blob')
        return self.get_blob(blob)

    # ---- campaign files ------------------------------------------------
    def upload_file(self, key, path):
        """Stream one local file to the bucket and return its admitted blob."""
        path = Path(path)
        size = path.stat().st_size
        if not 0 <= size <= MAX_BLOB:
            raise ValueError('campaign file exceeds the mailbox bound')
        digest = hashlib.sha256()
        with path.open('rb') as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b''):
                digest.update(chunk)
        meta = upload_identical(self.store, key, path, digest.hexdigest())
        if (int(meta.get('size', -1)) != size
                or (meta.get('metadata') or {}).get('sha256') != digest.hexdigest()):
            raise MailboxError(f'{key}: uploaded blob receipt mismatch')
        return {'object': key, 'sha256': digest.hexdigest(), 'size': size}

    def send_local(self, host, command, local, *, operation_id=None):
        """Run one guest command whose stdin is a local file, through the bucket."""
        index = self.index_of(host)
        operation_id = operation_id or self.next_operation()
        blob = self.upload_file(self.transfer_key(index, operation_id, 'stdin'), local)
        reference = self.mailbox.submit(
            index, [SHELL, '-c', command], operation_id=operation_id,
            timeout_seconds=self.command_timeout(None), stdin=blob,
            stdout_object=self.transfer_key(index, operation_id, 'stdout'))
        return self.finish(host, reference)

    def send_file(self, host, path, local, *, operation_id=None, mode=None):
        """Copy one local file to a guest path through the bucket.

        A streamed copy creates the destination with the writer's umask, so a
        caller that stages an executable must name its mode.
        """
        destination = Path(path)
        command = (f'mkdir -p {shlex.quote(str(destination.parent))} && '
                   f'cat > {shlex.quote(str(destination))}')
        if mode is not None:
            command += f' && chmod {mode:o} {shlex.quote(str(destination))}'
        return self.send_local(
            host, command, local, operation_id=operation_id)

    def staging_key(self, name, digest):
        """The one bucket key of a tree under this run, addressed by its digest."""
        return f'runs/{self.run_id}/staging/{name}/{digest}.tar.gz'

    def _stage_archive(self, key, local_dir, digest):
        """Publish one tree under its digest key; never upload the same bytes twice."""
        try:
            head = self.store.head(key)
        except Exception as exc:
            if getattr(exc, 'status', None) != 404:
                raise
        else:
            if (head.get('metadata') or {}).get('tree_sha256') == digest:
                return head
            raise MailboxError(f'{key}: staged tree object holds another digest')
        handle, name = tempfile.mkstemp(suffix='.tar.gz')
        os.close(handle)
        archive = Path(name)
        try:
            with tarfile.open(archive, 'w:gz', compresslevel=1) as bundle:
                for entry in sorted(Path(local_dir).iterdir()):
                    bundle.add(entry, arcname=entry.name, recursive=True)
            try:
                return self.store.upload(
                    key, archive, content_type='application/gzip', if_generation_match=0,
                    metadata={'tree_sha256': digest})
            except Exception as exc:
                if getattr(exc, 'status', None) != 412:
                    raise
                head = self.store.head(key)
                if (head.get('metadata') or {}).get('tree_sha256') != digest:
                    raise MailboxError(f'{key}: staged tree object holds another digest') from exc
                return head
        finally:
            archive.unlink()

    def _discard_transfer(self, key):
        """Drop the per-operation copy; the digest-addressed tree stays."""
        try:
            head = self.store.head(key)
            self.store.delete(key, if_generation_match=head['generation'])
        except Exception as exc:
            if getattr(exc, 'status', None) == 404:
                return
            print(f'{key}: transfer copy not removed: {exc}', file=sys.stderr)

    def stage_tree(self, host, local_dir, guest_dir, *, operation_id=None):
        """Copy one local directory to a guest directory once per run.

        The build bundle (1.1 GB), the fixture (752 MB) and the schema are the
        same bytes for every cell of a fleet. The first cell uploads the tree
        under a digest-addressed key and the guest records that digest in a
        `.staged` marker; every later cell transfers nothing. A guest that does
        not hold the tree receives one server-side copy of the staged object,
        not a second upload from the workstation.
        """
        local_dir = Path(local_dir)
        if not local_dir.is_dir():
            raise ValueError(f'{local_dir}: not a campaign directory')
        index = self.index_of(host)
        destination = Path(guest_dir)
        marker = destination.parent / STAGE_ROOT / destination.name
        digest = tree_digest(local_dir)
        code, out, _err = self.execute(
            host, f'cat {shlex.quote(str(marker))} 2>/dev/null || true')
        if code == 0 and out.decode('utf-8', 'replace').strip() == digest:
            return (0, b'', b'')
        key = self.staging_key(destination.name, digest)
        self._stage_archive(key, local_dir, digest)
        staged = self.store.head(key)
        operation_id = operation_id or self.next_operation()
        blob = {'object': self.transfer_key(index, operation_id, 'stdin'),
                'sha256': (staged.get('metadata') or {}).get('sha256'),
                'size': int(staged.get('size', -1))}
        if not isinstance(blob['sha256'], str) or blob['size'] < 0:
            raise MailboxError(f'{key}: staged tree receipt is incomplete')
        copied = self.store.copy(key, blob['object'], if_generation_match=0)
        if str(copied.get('size', -1)) != str(blob['size']):
            raise MailboxError(f'{blob["object"]}: staged copy size mismatch')
        reference = self.mailbox.submit(
            index, [SHELL, '-c',
                    f'mkdir -p {shlex.quote(str(destination))} {shlex.quote(str(marker.parent))} && '
                    f'tar -xzf - -C {shlex.quote(str(destination))} && '
                    f'printf %s {digest} > {shlex.quote(str(marker))}'],
            operation_id=operation_id, timeout_seconds=self.command_timeout(None),
            stdin=blob, stdout_object=self.transfer_key(index, operation_id, 'stdout'))
        result = self.finish(host, reference)
        self._discard_transfer(blob['object'])
        return result

    def run_driver(self, host, script, argv=(), *, timeout_seconds=None, operation_id=None):
        """Run one admitted orchestrator script on the coordinator host.

        `manual_sui.py`, `stage3_campaign.py` and `fault_cells.py` are written
        for the coordinator host: their `run.py`, arm A and fault coordinator
        are local children that must reach the owners, so the whole orchestrator
        runs there as one bounded request. Its stdout spills to the bucket.
        """
        if not isinstance(script, str) or not script.startswith('/'):
            raise ValueError('an absolute admitted script is required')
        # The orchestrator and its children import modules from the staged
        # build tree; bytecode written there changes the frozen source
        # inventory that the next cell verifies.
        command = 'exec env PYTHONDONTWRITEBYTECODE=1 ' + ' '.join(
            [shlex.quote(gcp_runtime.GUEST_PYTHON), shlex.quote(script)]
            + [shlex.quote(str(item)) for item in argv])
        code, out, err = self.finish(host, self.submit(
            host, command, operation_id=operation_id, timeout_seconds=timeout_seconds))
        return code, out, err

    # ---- boot ----------------------------------------------------------
    def wait_workers(self, timeout_seconds=READY_SECONDS, *, require=None):
        """Wait for every guest's worker-ready object and return its receipts."""
        end = min(self.deadline, time.time() + timeout_seconds)
        ready = {}
        while len(ready) < len(self.fleet):
            for host in self.fleet:
                if host['name'] in ready:
                    continue
                key = f'runs/{self.run_id}/qualification/{host["name"]}/worker-ready.json'
                try:
                    meta = self.store.head(key)
                    receipt = json.loads(self.store.get(key, generation=meta['generation'],
                                                       max_bytes=1024 * 1024))
                except Exception as exc:
                    if getattr(exc, 'status', None) != 404:
                        raise
                    continue
                if (not isinstance(receipt, dict) or receipt.get('complete') is not True
                        or receipt.get('run_id') != self.run_id
                        or receipt.get('source_sha256') != self.source_sha256
                        or receipt.get('deadline_utc') != self.deadline_utc
                        or receipt.get('instance_id') != str(host['id'])
                        or receipt.get('instance_name') != host['name']):
                    raise MailboxError(f'{host["name"]}: worker readiness identity mismatch')
                ready[host['name']] = receipt
            if len(ready) == len(self.fleet):
                break
            if time.time() >= end:
                missing = sorted(host['name'] for host in self.fleet if host['name'] not in ready)
                raise MailboxTimeout('worker readiness missing on ' + ', '.join(missing))
            time.sleep(self.poll_seconds)
        if require is not None:
            for name, receipt in ready.items():
                if receipt.get('manifest_sha256') != require:
                    raise MailboxError(f'{name}: worker manifest differs from the sealed package')
        return ready

    @classmethod
    def from_state(cls, path, api, *, bucket=None, timeout_seconds=None):
        """Build the executor from a `gcp_manual_compute.py` fleet state file."""
        state = json.loads(Path(path).read_text())
        fleet = state.get('fleet') or [record['fleet'] for record in state.get('instances', [])
                                       if record.get('fleet')]
        if len(fleet) != state.get('host_count'):
            raise ValueError('fleet state does not describe every host')
        bucket = bucket or state.get('bucket')
        if not isinstance(bucket, str) or not bucket:
            raise ValueError('fleet state names no artifact bucket')
        return cls(api, bucket=bucket, run_id=state['run_id'], fleet=fleet,
                   source_sha256=state['source_sha256'], deadline_utc=state['deadline'],
                   timeout_seconds=timeout_seconds)


BLOCK_SIZE_QUEUE_FIELDS = ("logical_block_size", "physical_block_size", "minimum_io_size",
                           "optimal_io_size", "max_hw_sectors_kb")
# Read-only capture of the real block sizes of one host's NVMe devices. Local
# SSDs report transport "pcie"; an attached NVMe-oF namespace reports "rdma" or
# "tcp". Partitions are skipped, so one line describes one namespace. The nvme
# CLI is used only when the image already carries it; its LBA format lines are
# optional evidence, never a requirement.
BLOCK_SIZES_SCRIPT = r"""set -eu
block_root=${TH_BLOCK_ROOT:-/sys/class/block}
nvme_root=${TH_SYS_NVME:-/sys/class/nvme}
for dev in "$block_root"/nvme*n*; do
  [ -d "$dev/queue" ] || continue
  name=${dev##*/}
  case "$name" in *p[0-9]*) continue ;; esac
  controller=${name%n*}
  transport=unknown
  if [ -r "$nvme_root/$controller/transport" ]; then
    transport=$(cat "$nvme_root/$controller/transport")
  fi
  model=
  if [ -r "$dev/device/model" ]; then model=$(cat "$dev/device/model"); fi
  firmware=
  if [ -r "$dev/device/firmware_rev" ]; then firmware=$(cat "$dev/device/firmware_rev"); fi
  logical=$(cat "$dev/queue/logical_block_size")
  physical=$(cat "$dev/queue/physical_block_size")
  min_io=$(cat "$dev/queue/minimum_io_size")
  opt_io=$(cat "$dev/queue/optimal_io_size")
  max_hw=$(cat "$dev/queue/max_hw_sectors_kb")
  printf 'device\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
    "$name" "$transport" "$logical" "$physical" "$min_io" "$opt_io" "$max_hw" "$model" "$firmware"
  if command -v nvme >/dev/null 2>&1; then
    nvme id-ns -H "/dev/$name" 2>/dev/null | sed -n 's/^[[:space:]]*LBA Format.*/lba\t'"$name"'\t&/p' || true
  fi
done
"""


def _bounded_text(value, limit=160):
    value = ' '.join(str(value).split())
    return value[:limit]


def parse_block_sizes(text, *, maximum_devices=64):
    """Parse the capture script output into a bounded artifact.

    The parser rejects a truncated or malformed line instead of inventing a
    value; a device without readable queue attributes is omitted.
    """
    if not isinstance(text, str) or len(text.encode()) > 1024 * 1024:
        raise ValueError('block-size capture output exceeds its bound')
    devices, lba = [], {}
    for line in text.splitlines():
        fields = line.split('\t')
        if fields[0] == 'device' and len(fields) == 10:
            name, transport = fields[1], fields[2]
            if not re.fullmatch(r'nvme[0-9]+n[0-9]+', name):
                raise ValueError('invalid NVMe device name')
            if transport not in ('pcie', 'rdma', 'tcp', 'unknown'):
                raise ValueError('invalid NVMe transport')
            values = {}
            for key, raw in zip(BLOCK_SIZE_QUEUE_FIELDS, fields[3:8]):
                if not re.fullmatch(r'[0-9]{1,20}', raw):
                    raise ValueError('invalid block size attribute ' + key)
                value = int(raw)
                if value > 2**32:
                    raise ValueError('block size attribute exceeds its bound')
                values[key] = value
            lba.pop(name, None)
            devices.append({'name': name,
                            'kind': 'local' if transport == 'pcie' else 'fabric',
                            'transport': transport, **values,
                            'model': _bounded_text(fields[8]) or None,
                            'firmware_rev': _bounded_text(fields[9]) or None})
        elif fields[0] == 'lba' and len(fields) == 3:
            lba.setdefault(fields[1], []).append(_bounded_text(fields[2], 200))
        elif line.strip():
            raise ValueError('unrecognized block-size capture line')
    if len(devices) > maximum_devices:
        raise ValueError('block-size capture lists too many devices')
    for device in devices:
        formats = lba.get(device['name'])
        device['lba_formats'] = formats[:16] if formats else None
    return {'schema_version': 1, 'source': 'sysfs_read_only', 'devices': devices}


def local_block_sizes():
    """Capture this host's devices once; used by the local rehearsal."""
    import subprocess
    completed = subprocess.run(['/bin/sh', '-eu', '-c', BLOCK_SIZES_SCRIPT],
                               capture_output=True, text=True, timeout=60, check=False)
    if completed.returncode != 0:
        raise RuntimeError('local block-size capture failed: ' + _bounded_text(completed.stderr, 300))
    return parse_block_sizes(completed.stdout)


def capture_block_sizes(mailbox, fleet, output):
    """Capture every host's block sizes once per fleet, before any cell runs."""
    if not isinstance(fleet, (list, tuple)) or not fleet:
        raise ValueError('block-size capture requires the admitted fleet')
    hosts = []
    for host in sorted(fleet, key=lambda item: item['index']):
        operation = 'block-sizes-' + str(host['index'])
        if hasattr(mailbox, 'finish'):
            reference = mailbox.submit(host['name'], BLOCK_SIZES_SCRIPT,
                                       operation_id=operation, timeout_seconds=120)
            exit_code, stdout, stderr = mailbox.finish(host['name'], reference)
        else:
            reference = mailbox.submit(host['index'], ['/bin/sh', '-c', BLOCK_SIZES_SCRIPT],
                                       operation_id=operation, timeout_seconds=120)
            receipt = mailbox.wait(reference, timeout_seconds=120)
            exit_code = receipt['exit_code']
            stdout, stderr = receipt['stdout'], receipt['stderr']
        role = 'coordinator' if host['index'] == 0 else 'owner-' + str(host['index'] - 1)
        row = {'name': host['name'], 'index': host['index'], 'role': role}
        if exit_code != 0:
            row.update({'available': False,
                        'reason': _bounded_text(stderr, 300) or 'capture exit ' + str(exit_code)})
        else:
            row.update({'available': True, **parse_block_sizes(stdout)})
        hosts.append(row)
    artifact = {
        'schema_version': 1, 'scope': 'fleet_readiness', 'hosts': hosts,
        'limitations': [
            'campaign NVMe-oF namespaces are created per case after readiness and '
            'are not in this artifact',
            'kernel NVMe-oF RDMA read latency is measured from Tidehunter read_io / '
            'read_io_inline stage counters (submit to CQE) in every read cell, and '
            'from the per-flight trace in the two diagnostic cells']}
    raw = json.dumps(artifact, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()
    if len(raw) > 256 * 1024:
        raise ValueError('block-size artifact exceeds its bound')
    path = Path(output) / 'block-sizes.json'
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(raw)
    return artifact


def publish(store, config, state, package_dir, revision, spec, fleet, *, guest_roots=None):
    """Stage the sealed package and the runtime the guests' bootstrap waits for.

    The Sui campaign's package is the focused package plus the Sui archives, so
    it is admitted under the focused profile while the runtime carries the Sui
    specification. Both objects land where `gcp_bootstrap.startup_script` waits
    for them.
    """
    admission = dict(spec, mode='focused') if spec.get('suite') == 'sui' else spec
    receipt, _source = manual_campaign._admit_package(Path(package_dir).resolve(strict=True),
                                                      revision, admission)
    if admission.get('suite') == 'sui':
        admit_nvmet_fix(receipt)
    prefix = 'runs/' + state['run_id'] + '/'
    key = prefix + 'package.tar'
    package = dict(receipt, object_key=key)
    package['generation'] = str(upload_identical(store, key, receipt['archive_path'],
                                                 receipt['sha256'])['generation'])
    replace_object(store, prefix + 'package.json', gcp_runtime._encode(package))
    runtime = gcp_runtime.build_runtime_config(
        dict(config, run_id=state['run_id']), fleet, package, spec, state['deadline'],
        run_id=state['run_id'], guest_roots=guest_roots)
    # A re-create under the same run ID may carry a different source; the
    # runtime must then replace the previous copy, and identical bytes reuse it.
    meta = replace_object(store, prefix + 'runtime.json', gcp_runtime._encode(runtime))
    return runtime, {'object': prefix + 'runtime.json',
                     'generation': str(meta['generation'])}


def release(store, state, host, script):
    """Release one guest's bootstrap gate with its exact immutable script."""
    if not isinstance(script, str) or not script:
        raise ValueError('a startup script is required')
    gate = {'run_id': state['run_id'], 'source_sha256': state['source_sha256'],
            'instance_id': str(host['id']), 'deadline_utc': state['deadline'],
            'script': script, 'sha256': hashlib.sha256(script.encode()).hexdigest()}
    replace_object(store, 'runs/' + state['run_id'] + '/qualification/' + host['name']
                   + '/gate.json', gcp_runtime._encode(gate))
    return gate


def gate_script(bucket, state):
    """The identity-bound startup script a fleet boots with before admission."""
    return manual_campaign._gate(bucket, state)


def with_flags(argv, extra):
    """Add driver flags ahead of a `--` passthrough, never behind it."""
    result = list(argv)
    if '--' in result:
        index = result.index('--')
        return result[:index] + list(extra) + result[index:]
    return result + list(extra)


def coordinator_of(state_path):
    """The coordinator host name of one recorded fleet (index 0)."""
    state = json.loads(Path(state_path).read_text())
    fleet = state.get('fleet') or [record['fleet'] for record in state.get('instances', [])
                                   if record.get('fleet')]
    if not fleet or fleet[0].get('index') != 0:
        raise ValueError('fleet state names no coordinator host')
    return fleet[0]['name']


def dispatch(args, *, coordinator, script_relative, trees=(), files=(), values=None,
             data_paths=()):
    """Stage this driver's inputs and run it on the coordinator host.

    `trees` and `files` are `(guest name, local path)` pairs staged under
    `runs/<run>` inside the guest root; `values` maps a flag to the guest name
    its value becomes; `data_paths` are the driver's declared on-host roots
    beside the campaign tree. Everything is staged under the run's local-SSD
    data root, and a cloud run proves that placement on every guest before the
    first byte is staged. The coordinator runs the admitted package copy of this
    script, with the guest metadata identity, so it writes the owner requests
    itself.
    """
    remote = open_executor(args)
    state_path = Path(args.fleet_state)
    state = json.loads(state_path.read_text())
    campaign = gcp_runtime.run_data_root(state['run_id']) / 'campaign'
    if cloud_run(args):
        require_data_root(remote, state['run_id'], [campaign, *data_paths])
    for name, local in trees:
        remote.stage_tree(coordinator, local, campaign / name)
    for name, local in files:
        remote.send_file(coordinator, campaign / name, local)
    remote.send_file(coordinator, campaign / 'fleet-state.json', state_path)
    remote.send_file(coordinator, campaign / 'config.json', Path(args.fleet_config).resolve())
    argv = rewrite([item for item in sys.argv[1:] if item != '--on-coordinator'],
                   {flag: str(campaign / name) for flag, name in (values or {}).items()})
    argv = with_flags(argv, ['--on-coordinator', '--guest-token',
                            '--fleet-state', str(campaign / 'fleet-state.json'),
                            '--fleet-config', str(campaign / 'config.json')])
    script = f'/mnt/tidehunter/{state["run_id"]}/package/source/{script_relative}'
    code, out, err = remote.run_driver(coordinator, script, argv,
                                       timeout_seconds=getattr(args, 'coordinator_seconds', None))
    sys.stdout.write(out.decode('utf-8', 'replace'))
    sys.stderr.write(err.decode('utf-8', 'replace'))
    return code


def rewrite(argv, values):
    """Replace the values of named flags in an existing argument vector.

    Both `--flag value` and `--flag=value` forms are replaced, because argparse
    accepts either and an equal-form path would otherwise reach the coordinator
    unchanged. A flag absent from `argv` keeps its own default on the guest, so
    a caller maps only the paths that exist on the workstation.
    """
    result = [str(item) for item in argv]
    for index, item in enumerate(result):
        if item == '--':
            break
        for flag, value in values.items():
            if item == flag:
                if index + 1 < len(result):
                    result[index + 1] = str(value)
            elif item.startswith(flag + '='):
                result[index] = flag + '=' + str(value)
    return result


def load_config(path=None):
    """The campaign configuration that names the project and the bucket."""
    return json.loads(Path(path or Path(__file__).with_name('config.json')).read_text())


def open_executor(args):
    """The one constructor swap the drivers make: mailbox, or SSH for a rehearsal.

    The caller supplies `args.gcloud_ssh`, `args.zone`, `args.fleet_state`,
    `args.fleet_config` and `args.guest_token`; `args.iap` and
    `args.tunnel_through_iap` are accepted because the two SSH flags have
    different names in the existing drivers. `--guest-token` selects the guest
    metadata identity, which is what an orchestrator running on the coordinator
    uses to write requests for the owners.
    """
    if args.gcloud_ssh:
        if not args.zone:
            raise SystemExit('--gcloud-ssh needs --zone')
        return host_exec.GcloudSsh(args.zone, iap=getattr(args, 'tunnel_through_iap', False)
                                   or getattr(args, 'iap', False))
    if args.fleet_state is None:
        raise SystemExit('a campaign run needs --fleet-state, or --gcloud-ssh for a rehearsal')
    config = load_config(args.fleet_config)
    guest = bool(getattr(args, 'guest_token', False))
    if not guest and gcp_api.rehearsal_endpoint() is None:
        # Every advertised stage is paid. Refuse before the first request when
        # the workstation or the delegated bench-guest identity cannot mint.
        receipt = gcp_api.require_paid_credentials(
            config, Path(sys.argv[0]).stem + '-dispatch')
        gcp_api.record_credential_receipt(
            Path(args.fleet_state).with_name('credentials-gate.json'), receipt)
    # The workstation cannot read the campaign bucket as its own user. Every
    # laptop-side client delegates to the campaign service account; the
    # coordinator uses its own metadata identity.
    api = gcp_api.campaign_client(config, guest=guest)
    return MailboxExec.from_state(args.fleet_state, api, bucket=config['bucket'])


__all__ = ['MailboxError', 'MailboxTimeout', 'MailboxRefused', 'MailboxUnknownHost',
           'MailboxExec', 'sui_spec', 'publish', 'release', 'gate_script', 'load_config',
           'open_executor', 'rewrite', 'with_flags', 'coordinator_of', 'dispatch',
           'cloud_run', 'data_root', 'admit_data_roots', 'require_data_root',
           'tree_digest', 'admit_nvmet_fix', 'admit_package_nvmet_fix']
