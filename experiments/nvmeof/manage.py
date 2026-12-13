#!/usr/bin/env python3
"""Manage one explicitly owned Linux nvmet export or initiator connection.

Run as trusted root. State directories must be private, local and persistent.
No operation removes an image or invokes a global NVMe disconnect.
"""
import argparse
import errno
import fcntl
import ipaddress
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import struct
import sys
import time
import uuid

CONFIG = Path('/sys/kernel/config/nvmet')
SYS_NVME = Path('/sys/class/nvme')
SYS_SUBSYSTEM = Path('/sys/class/nvme-subsystem')
SYS_BLOCK = Path('/sys/class/block')
DEV = Path('/dev')
NQN = re.compile(r'^nqn\.[A-Za-z0-9][A-Za-z0-9.:-]{1,218}$')
CONTROLLER = re.compile(r'^nvme[0-9]+$')


class InventoryTimeout(ValueError):
    """A complete controller or namespace inventory exceeded its deadline."""


def fail(message):
    raise ValueError(message)


def nqn(value):
    if not isinstance(value, str) or not NQN.fullmatch(value):
        fail('invalid NQN')
    return value


# Sealed controllers default to 4 I/O queues of depth 128 (decision of the
# 2026-11-06 follow-up; the 2026-11-06 run set no queue flags, so sealed results
# are not comparable). queue_count includes the admin queue and sqsize is
# zero-based, as in the Rust live connector. The effective geometry is always
# read back from sysfs and any mismatch refuses admission.
DEFAULT_NR_IO_QUEUES = 4
DEFAULT_QUEUE_SIZE = 128


def queue_geometry_request(args):
    """Return the (nr_io_queues, queue_size) to request; both default together."""
    queues = getattr(args, 'nr_io_queues', None)
    size = getattr(args, 'queue_size', None)
    if queues is None and size is None:
        return DEFAULT_NR_IO_QUEUES, DEFAULT_QUEUE_SIZE
    if type(queues) is not int or not 1 <= queues <= 64:
        fail('nr_io_queues out of range or not paired with queue_size')
    if type(size) is not int or not 2 <= size <= 1024:
        fail('queue_size out of range or not paired with nr_io_queues')
    return queues, size


def poll_queues_request(args):
    """Return the number of poll queues to request; default 0."""
    poll = getattr(args, 'nr_poll_queues', 0)
    if poll is None:
        poll = 0
    if type(poll) is not int or not 0 <= poll <= 4:
        fail('nr_poll_queues must be 0..4')
    return poll

def sysfs_unsigned(path):
    text = path.read_text().strip()
    if not text.isascii() or not text.isdigit():
        fail('invalid controller attribute ' + path.name)
    return int(text)


def verify_queue_geometry(ctrl, requested, poll_queues=0):
    """Read the kernel's effective geometry back; refuse any mismatch or
    unreadable attribute."""
    observed = {'queue_count': sysfs_unsigned(ctrl / 'queue_count'),
                'sqsize': sysfs_unsigned(ctrl / 'sqsize')}
    queues, size = requested
    if observed['queue_count'] != queues + poll_queues + 1 or observed['sqsize'] != size - 1:
        fail('unexpected controller queue geometry: queue_count=%d, sqsize=%d (requested nr_io_queues=%d, '
             'nr_poll_queues=%d, queue_size=%d)'
             % (observed['queue_count'], observed['sqsize'], queues, poll_queues, size))
    row = {'nr_io_queues': queues, 'queue_size': size}
    if poll_queues:
        row['nr_poll_queues'] = poll_queues
    return {'requested': row, 'observed': observed}


def export_target(value):
    if value in ('kernel', 'kernel_direct'):
        return value
    if not isinstance(value, dict) or set(value) != {'spdk'} or not isinstance(value['spdk'], dict):
        fail('explicit kernel, kernel_direct or SPDK export target required')
    target = value['spdk']
    if set(target) != {'rpc_socket', 'pid', 'process_start_ticks', 'bdev_name', 'image_path'}:
        fail('invalid SPDK target identity fields')
    if any(type(target[k]) is not int or target[k] <= 0 for k in ('pid', 'process_start_ticks')):
        fail('invalid SPDK target process identity')
    if not isinstance(target['bdev_name'], str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,128}', target['bdev_name']):
        fail('invalid SPDK bdev name')
    for key in ('rpc_socket', 'image_path'):
        path = target[key]
        if not isinstance(path, str) or not Path(path).is_absolute() or any(p in ('.', '..') for p in path.split('/')):
            fail('SPDK target paths must be absolute canonical paths')
    return value


def manifest(path):
    path = Path(path)
    if not path.is_absolute() or '..' in path.parts or path.resolve() != path:
        fail('manifest must be an absolute canonical path without symlinks')
    if path.name != 'manifest.json' or not path.is_file():
        fail('expected admitted export manifest.json')
    data = json.loads(path.read_text())
    nqn(data['nqn'])
    if data['version'] != 1 or type(data['nsid']) is not int or not 1 <= data['nsid'] < 0xffffffff:
        fail('unsupported manifest version or namespace ID')
    if type(data['image_len']) is not int or type(data['block_size']) is not int or data['block_size'] not in (512, 1024, 2048, 4096) or data['image_len'] <= 0 or data['image_len'] % data['block_size']:
        fail('invalid namespace geometry')
    ident = data['export_uuid']
    if not isinstance(ident, list) or len(ident) != 16 or any(type(x) is not int or not 0 <= x <= 255 for x in ident):
        fail('invalid export UUID')
    name = data.get('file', 'image.wal')
    if (not isinstance(name, str) or not name or name in ('.', '..') or name.startswith('.')
            or name != Path(name).name):
        fail('invalid image file name')
    data['file'] = name
    data['uuid_string'] = str(uuid.UUID(bytes=bytes(ident)))
    return data


def admit_writable_manifest(data, writable):
    """A writable connect is bound to the reviewed scratch export only."""
    if writable and data.get('file', 'image.wal') != 'floor-scratch.bin':
        fail('writable connect requires the reviewed scratch export')
    return data


def image_for(path, data):
    image = path.parent / data.get('file', 'image.wal')
    st = image.lstat()
    if not stat.S_ISREG(st.st_mode) or st.st_nlink != 1 or st.st_size != data['image_len']:
        fail('image must be an exclusive regular file with the manifest length')
    # nvmet opens by path; no untrusted actor may replace the image or its parents.
    for part in [image, *image.parents]:
        s = part.lstat()
        if s.st_uid != 0 or s.st_mode & 0o022:
            fail('image and all parent directories must be root-owned and not group/world writable')
    return image


def readiness(transport, target):
    """Inspect local prerequisites only; an active port is not a proven route."""
    missing = []
    checks = {}
    def check(name, ok):
        checks[name] = bool(ok)
        if not ok:
            missing.append(name)
    check('root', os.geteuid() == 0)
    check('nvme_cli', shutil.which('nvme') is not None)
    required = ['nvmet', 'nvmet_' + transport] if target else ['nvme_fabrics', 'nvme_' + transport]
    if transport == 'rdma':
        required.append('rdma_cm')
    for module in required:
        check('kernel_module:' + module, (Path('/sys/module') / module).is_dir())
    check('nvmet_configfs' if target else 'nvme_fabrics_device',
          CONFIG.is_dir() if target else (DEV / 'nvme-fabrics').exists())
    ports = []
    if transport == 'rdma':
        for state in Path('/sys/class/infiniband').glob('*/ports/*/state'):
            try:
                value = state.read_text().strip()
                layer = (state.parent / 'link_layer').read_text().strip()
                if value.startswith('4:') or value == 'ACTIVE':
                    device = state.parent.parent.parent
                    driver = device / 'device' / 'driver'
                    ports.append({'device': device.name, 'port': state.parent.name,
                                  'state': value, 'link_layer': layer,
                                  'driver': driver.resolve().name if driver.is_symlink() else None})
            except OSError:
                continue
        check('active_rdma_port', bool(ports))
    return {'role': 'target' if target else 'initiator', 'transport': transport,
            'ready': not missing and transport != 'rdma',
            'local_prerequisites_ready': not missing,
            'readiness_reason': ('rdma_cm_path_and_rc_capability_not_verified'
                                 if not missing and transport == 'rdma' else
                                 'missing_local_prerequisites' if missing else 'local_prerequisites_met'),
            'checks': checks, 'missing': missing,
            'active_rdma_ports': ports,
            'rdma_cm_path': 'not_verified' if transport == 'rdma' else 'not_applicable',
            'provider_rc_capability': 'not_verified' if transport == 'rdma' else 'not_applicable',
            'target_cache_policy': 'buffered_file_page_cache' if target else 'owner_verified_at_admission',
            'initiator_io': 'O_DIRECT'}


def preflight(transport, target):
    evidence = readiness(transport, target)
    if not evidence['local_prerequisites_ready']:
        fail('preflight failed: ' + ', '.join(evidence['missing']))
    return evidence


def run(argv, timeout=20, binary=False):
    try:
        return subprocess.run(argv, check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              timeout=timeout, text=not binary).stdout
    except subprocess.CalledProcessError as exc:
        detail = exc.stderr or exc.stdout or ''
        if isinstance(detail, bytes):
            detail = detail.decode('utf-8', errors='replace')
        fail(f'command failed ({exc.returncode}): {argv!r}: {detail.strip()}')


class StateDirectory:
    def __init__(self, fd):
        self.fd = fd

    def close(self):
        if self.fd is not None:
            fd, self.fd = self.fd, None
            os.close(fd)

    def __del__(self):
        self.close()


def trusted_directory(path):
    path = Path(path)
    if not path.is_absolute() or '..' in path.parts:
        fail('state path must be absolute without traversal')
    fd = os.open('/', os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        for component in ('/', *path.parts[1:]):
            if component != '/':
                child = os.open(component, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
                os.close(fd)
                fd = child
            st = os.fstat(fd)
            if st.st_uid != 0 or st.st_mode & 0o022:
                fail('state path ancestors must be root-owned and not group/world writable')
        return fd
    except BaseException:
        os.close(fd)
        raise


def save(directory, data):
    # Production retains the validated directory fd, never reopening a path.
    # A Path is accepted for isolated, nonprivileged unit fixtures only.
    fixture = not isinstance(directory, StateDirectory)
    dfd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW) if fixture else directory.fd
    temp = '.state-' + uuid.uuid4().hex
    try:
        fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=dfd)
        try:
            with os.fdopen(fd, 'w') as f:
                json.dump(data, f, sort_keys=True, separators=(',', ':'))
                f.write('\n')
                f.flush()
                os.fsync(f.fileno())
            os.replace(temp, 'state.json', src_dir_fd=dfd, dst_dir_fd=dfd)
            os.fsync(dfd)
        finally:
            try:
                os.unlink(temp, dir_fd=dfd)
            except FileNotFoundError:
                pass
    finally:
        if fixture:
            os.close(dfd)


def new_state(path, data):
    path = Path(path)
    if not path.name or path.name in ('.', '..'):
        fail('invalid state directory name')
    parent = trusted_directory(path.parent)
    try:
        os.mkdir(path.name, 0o700, dir_fd=parent)
        fd = os.open(path.name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)
        os.fsync(parent)
    finally:
        os.close(parent)
    directory = StateDirectory(fd)
    save(directory, data)
    return directory


def load_state(path, kind):
    fd = trusted_directory(path)
    directory = StateDirectory(fd)
    if os.fstat(fd).st_mode & 0o077:
        fail('state directory must be private')
    state_fd = os.open('state.json', os.O_RDONLY | os.O_NOFOLLOW, dir_fd=fd)
    with os.fdopen(state_fd, 'rb') as f:
        st = os.fstat(f.fileno())
        if not stat.S_ISREG(st.st_mode) or st.st_uid != 0 or st.st_mode & 0o077 or st.st_size > 1024 * 1024:
            fail('invalid state file')
        data = json.load(f)
    if data.get('version') != 1 or data.get('kind') != kind:
        fail('invalid state kind/version')
    return directory, data


def put(path, value):
    path.write_text(str(value))


def enable_buffered_io(namespace, target='kernel'):
    if target not in ('kernel', 'kernel_direct'):
        fail('kernel target kind required')
    attribute = namespace / 'buffered_io'
    expected = '0' if target == 'kernel_direct' else '1'
    put(attribute, expected)
    observed = attribute.read_text().strip()
    if observed != expected:
        fail('target buffered_io readback failed')
    return int(observed)


def owned_link(path, destination):
    if path.is_symlink():
        if path.resolve() != destination.resolve():
            fail('owned link points elsewhere: ' + str(path))
        path.unlink()
    elif path.exists():
        fail('unexpected non-link at ' + str(path))


def object_identity(path):
    st = path.lstat()
    if not stat.S_ISDIR(st.st_mode):
        fail('owned configfs object is not a directory: ' + str(path))
    return [st.st_dev, st.st_ino]


def verify_owned_object(s, flag, path):
    if s.get(flag) and path.exists():
        if s.get(flag + '_identity') != object_identity(path):
            fail('owned configfs object was replaced: ' + str(path))


def verify_owned_link(path, destination):
    if path.is_symlink():
        if path.resolve() != destination.resolve():
            fail('owned link points elsewhere: ' + str(path))
    elif path.exists():
        fail('unexpected non-link at ' + str(path))


def target_cleanup(directory, s):
    if s.get('phase') == 'cleaned':
        return
    nqn(s['nqn']); nqn(s['hostnqn'])
    port = CONFIG / 'ports' / str(int(s['port_id']))
    sub = CONFIG / 'subsystems' / s['nqn']
    host = CONFIG / 'hosts' / s['hostnqn']
    ns = sub / 'namespaces' / str(int(s['nsid']))
    # Check every extant object and link before the first mutation. Inode plus
    # filesystem identity prevents a retry from touching a replacement object.
    for flag, path in [('subsystem', sub), ('host', host), ('port', port), ('namespace', ns)]:
        verify_owned_object(s, flag, path)
    if s.get('port') and s.get('subsystem'):
        verify_owned_link(port / 'subsystems' / s['nqn'], sub)
    if s.get('subsystem') and s.get('host'):
        verify_owned_link(sub / 'allowed_hosts' / s['hostnqn'], host)
    if s.get('port') and s.get('subsystem'):
        owned_link(port / 'subsystems' / s['nqn'], sub)
    if s.get('namespace'):
        if ns.exists():
            put(ns / 'enable', '0')
            ns.rmdir()
        s['namespace'] = False
        save(directory, s)
    if s.get('subsystem') and s.get('host'):
        owned_link(sub / 'allowed_hosts' / s['hostnqn'], host)
    for flag, path in [('subsystem', sub), ('host', host), ('port', port)]:
        if s.get(flag):
            if path.exists():
                path.rmdir()
            s[flag] = False
            save(directory, s)
    s['phase'] = 'cleaned'
    save(directory, s)


def target_setup(args):
    target = getattr(args, 'target_kind', 'kernel')
    if target not in ('kernel', 'kernel_direct'):
        fail('kernel target kind required')
    readiness_evidence = preflight(args.transport, True)
    mpath = Path(args.manifest)
    m = manifest(mpath)
    image = image_for(mpath, m)
    hostnqn = nqn(args.hostnqn)
    addr = ipaddress.ip_address(args.address)
    if not 1 <= args.port_id <= 65535 or not 1 <= args.service <= 65535:
        fail('port ID/service out of range')
    sub = CONFIG / 'subsystems' / m['nqn']
    host = CONFIG / 'hosts' / hostnqn
    port = CONFIG / 'ports' / str(args.port_id)
    if any(p.exists() for p in (sub, host, port)):
        fail('subsystem, host or port already exists; refusing to share')
    s = {'version': 1, 'kind': 'target', 'phase': 'creating', 'manifest': str(mpath),
         'image': str(image), 'image_device': image.stat().st_dev, 'image_inode': image.stat().st_ino,
         'nqn': m['nqn'], 'hostnqn': hostnqn, 'nsid': m['nsid'], 'uuid': m['uuid_string'],
         'port_id': args.port_id, 'service': args.service, 'address': str(addr),
         'transport': args.transport, 'target_implementation': target,
         'target_cache': ('direct_file_no_OS_pagecache' if target == 'kernel_direct'
                          else 'buffered_file_page_cache'),
         'preflight': readiness_evidence,
         'initiator_cache': 'O_DIRECT required by reader', 'created_at_unix_ns': time.time_ns()}
    directory = new_state(args.state, s)
    try:
        for flag, path in [('subsystem', sub), ('host', host), ('port', port)]:
            path.mkdir()
            s[flag] = True
            s[flag + '_identity'] = object_identity(path)
            save(directory, s)
        put(sub / 'attr_allow_any_host', '0')
        (sub / 'allowed_hosts' / hostnqn).symlink_to(host)
        ns = sub / 'namespaces' / str(m['nsid'])
        ns.mkdir()
        s['namespace'] = True
        s['namespace_identity'] = object_identity(ns)
        save(directory, s)
        put(ns / 'device_path', image)
        put(ns / 'device_uuid', m['uuid_string'])
        # nvmet permits this policy change only before namespace enable.
        s['buffered_io'] = enable_buffered_io(ns, target)
        s['target_cache_verified'] = True
        put(ns / 'enable', '1')
        for key, value in [('addr_trtype', args.transport), ('addr_adrfam', 'ipv4' if addr.version == 4 else 'ipv6'),
                           ('addr_traddr', addr), ('addr_trsvcid', args.service)]:
            put(port / key, value)
        if (port / 'addr_trtype').read_text().strip() != args.transport:
            fail('target transport readback failed')
        s['selected_transport'] = args.transport
        (port / 'subsystems' / m['nqn']).symlink_to(sub)
        s['phase'] = 'published_unprotected'; save(directory, s)
    except BaseException:
        target_cleanup(directory, s)
        raise
    return s


def controllers():
    # scandir propagates permission/I/O failures rather than treating an
    # unreadable sysfs directory as an empty inventory.
    with os.scandir(SYS_NVME) as entries:
        return {entry.name for entry in entries if CONTROLLER.fullmatch(entry.name)}


def controller_snapshot(timeout=5.0):
    """Return two matching complete sysfs inventories, or fail closed.

    A controller can disappear between enumeration and attribute reads while a
    different owned disconnect is running. ENOENT and ENODEV require a rescan,
    never an inference that an enumerated controller is absent.
    """
    if timeout <= 0:
        fail('positive controller inventory timeout required')
    deadline = time.monotonic() + timeout
    previous = None
    while True:
        current = None
        try:
            names = controllers()
            candidate = {}
            for name in sorted(names):
                path = SYS_NVME / name
                before = path.stat().st_ino
                nqn_value = (path / 'subsysnqn').read_text().strip()
                transport = (path / 'transport').read_text().strip()
                address = (path / 'address').read_text().strip()
                after = path.stat().st_ino
                if before != after:
                    raise FileNotFoundError('controller changed during inventory')
                if not nqn_value or not transport or not address:
                    fail('controller inventory contains an empty identity attribute')
                candidate[name] = {'nqn': nqn_value, 'transport': transport,
                                   'address': address, 'inode': before}
            if controllers() == names:
                current = candidate
        except OSError as exc:
            if not isinstance(exc, FileNotFoundError) and exc.errno != errno.ENODEV:
                raise
        if current is not None and current == previous:
            return current
        previous = current
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise InventoryTimeout('controller inventory did not stabilize; controller identity remains unknown')
        time.sleep(min(.02, remaining))


def controller_matches(identity, expected_nqn, transport, address, service):
    if identity['nqn'] != expected_nqn or identity['transport'] != transport:
        return False
    fields = dict(item.split('=', 1) for item in identity['address'].split(',') if '=' in item)
    return fields.get('traddr') == address and fields.get('trsvcid') == str(service)

def new_controller_matches(before, current, expected_nqn, transport, address, service):
    """Select only a new, exact requested identity; unrelated churn is irrelevant."""
    candidates = [(name, identity) for name, identity in current.items()
                  if identity['nqn'] == expected_nqn]
    if (len(candidates) > 1 or any(
            (name in before and before[name]['inode'] == identity['inode'])
            or not controller_matches(identity, expected_nqn, transport, address, service)
            for name, identity in candidates)):
        fail('requested NQN has ambiguous controller identity')
    return [name for name, _ in candidates]


def delete_controller(ctrl, identity, expected_attrs=None):
    """Delete one verified sysfs object, not a replacement at the same name.

    A vanished object is benign here. The caller must still prove final absence
    with complete inventories before it releases any ownership state.
    """
    if not isinstance(ctrl, str) or not CONTROLLER.fullmatch(ctrl):
        fail('invalid recorded controller')
    if expected_attrs is not None and set(expected_attrs) != {'hostnqn'}:
        fail('only the expected host NQN may supplement controller identity')
    hostnqn = (expected_attrs or {}).get('hostnqn', identity.get('hostnqn'))
    attributes = {'subsysnqn': identity['nqn'], 'hostnqn': hostnqn,
                  'transport': identity['transport'], 'address': identity['address']}
    if any(not isinstance(value, str) or not value for value in attributes.values()):
        fail('complete controller identity including host NQN is required')
    try:
        directory = os.open(SYS_NVME / ctrl, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
        try:
            if os.fstat(directory).st_ino != identity['inode']:
                fail('recorded controller inode changed; refusing sysfs delete')
            for name, expected in attributes.items():
                attribute = os.open(name, os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW, dir_fd=directory)
                with os.fdopen(attribute, 'r') as stream:
                    if stream.read(4097).strip() != expected:
                        fail('recorded controller identity changed; refusing sysfs delete')
            attribute = os.open('delete_controller', os.O_WRONLY | os.O_CLOEXEC | os.O_NOFOLLOW,
                                dir_fd=directory)
            try:
                if os.write(attribute, b'1') != 1:
                    fail('controller delete write was incomplete')
            finally:
                os.close(attribute)
        finally:
            os.close(directory)
    except OSError as exc:
        if exc.errno not in (errno.ENOENT, errno.ENODEV):
            raise


def disconnect(s):
    ctrl = s.get('controller')
    if ctrl is None:
        return
    if not CONTROLLER.fullmatch(ctrl):
        fail('invalid recorded controller')
    inventory = controller_snapshot()
    identity = inventory.get(ctrl)
    if identity is None:
        if any(row['nqn'] == s['nqn'] for row in inventory.values()):
            fail('recorded controller absent but matching NQN remains; refusing to infer retirement')
        return
    if identity['nqn'] != s['nqn'] or identity['transport'] != s['transport']:
        fail('recorded controller identity changed; refusing disconnect')
    if 'controller_inode' not in s or identity['inode'] != s['controller_inode']:
        fail('recorded controller has been replaced; refusing disconnect')
    if identity['address'] != s['controller_address']:
        fail('recorded controller address changed; refusing disconnect')
    try:
        run(['nvme', 'disconnect', '-d', str(DEV / ctrl)])
    except ValueError:
        # A CLI failure can leave its controller live. Retry this exact object
        # once without libnvme, then retain the same complete absence proof.
        current = controller_snapshot()
        if current.get(ctrl) == identity:
            delete_controller(ctrl, identity, {'hostnqn': s.get('hostnqn')})
            current = controller_snapshot()
        if ctrl in current or any(row['nqn'] == s['nqn'] for row in current.values()):
            raise


def discovery_has_endpoint(value, expected_nqn, transport, address, service):
    if isinstance(value, list):
        return any(discovery_has_endpoint(v, expected_nqn, transport, address, service) for v in value)
    if not isinstance(value, dict):
        return False
    normalized = {str(k).lower().replace('_', ''): v for k, v in value.items()}
    if (normalized.get('subnqn') == expected_nqn
            and str(normalized.get('trtype', '')).lower() == transport
            and str(normalized.get('traddr', '')).strip() == address
            and str(normalized.get('trsvcid', '')).strip() == str(service)):
        return True
    return any(discovery_has_endpoint(v, expected_nqn, transport, address, service)
               for v in value.values())



def namespace_candidates(ctrl, m, timeout=5.0):
    """Require two complete matching scans; ENOENT and ENODEV reset stability."""
    if timeout <= 0:
        fail('positive namespace inventory timeout required')
    deadline = time.monotonic() + timeout
    previous = None
    while True:
        current = None
        try:
            current = _namespace_candidates_once(ctrl, m)
        except OSError as exc:
            if not isinstance(exc, FileNotFoundError) and exc.errno != errno.ENODEV:
                raise
        if current is not None and current == previous:
            return current
        previous = current
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise InventoryTimeout('namespace inventory did not stabilize; identity remains unknown')
        time.sleep(min(.02, remaining))


def _namespace_candidates_once(ctrl, m):
    ctrl_inode = ctrl.stat().st_ino
    ctrl_path = ctrl.resolve(strict=True)
    with os.scandir(SYS_SUBSYSTEM) as entries:
        subsystems = [SYS_SUBSYSTEM / entry.name for entry in entries if entry.name.startswith('nvme-subsys')]
    matches = []
    for subsystem in subsystems:
        with os.scandir(subsystem) as entries:
            names = {entry.name for entry in entries if CONTROLLER.fullmatch(entry.name)}
        if ctrl.name in names and (subsystem / ctrl.name).resolve(strict=True) == ctrl_path:
            matches.append((subsystem, names))
    if not matches:
        if ctrl.stat().st_ino != ctrl_inode:
            raise FileNotFoundError('controller changed during namespace inventory')
        return []
    if len(matches) != 1:
        fail('controller has ambiguous subsystem membership')
    subsystem, names = matches[0]
    if (subsystem / 'subsysnqn').read_text().strip() != m['nqn']:
        fail('subsystem NQN mismatch')
    if names != {ctrl.name} or (subsystem / ctrl.name).resolve(strict=True) != ctrl_path:
        fail('subsystem has multiple or unexpected controllers')
    subsystem_path = subsystem.resolve(strict=True)
    with os.scandir(SYS_BLOCK) as entries:
        paths = [SYS_BLOCK / entry.name for entry in entries
                 if re.fullmatch(r'nvme[0-9]+n[0-9]+', entry.name)]
    candidates = []
    for path in paths:
        if (path / 'device').resolve(strict=True) not in (ctrl_path, subsystem_path):
            continue
        if (path / 'nsid').read_text().strip() != str(m['nsid']):
            continue
        if ((path / 'uuid').read_text().strip().lower() != m['uuid_string']
                or (path / 'wwid').read_text().strip() != 'uuid.' + m['uuid_string']):
            fail('namespace UUID mismatch')
        candidates.append(path)
    if ctrl.stat().st_ino != ctrl_inode:
        raise FileNotFoundError('controller changed during namespace inventory')
    return candidates


def ensure_host_readonly(device):
    # This is an independent host guard, not proof of target write rejection.
    ensure_host_access(device, read_only=True)


def ensure_host_writable(device):
    """Clear the host block-device guard for the reviewed writable arm."""
    ensure_host_access(device, read_only=False)


def ensure_host_access(device, *, read_only):
    flags = os.O_RDONLY if read_only else os.O_RDWR
    fd = os.open(device, flags | os.O_CLOEXEC | os.O_NOFOLLOW)
    try:
        if not stat.S_ISBLK(os.fstat(fd).st_mode):
            fail('namespace device is not a block device')
        want = 1 if read_only else 0
        value = bytearray(4)
        fcntl.ioctl(fd, 0x125e, value, True)  # BLKROGET
        if struct.unpack('i', value)[0] != want:
            fcntl.ioctl(fd, 0x125d, struct.pack('i', want))  # BLKROSET: host guard only
            value = bytearray(4)
            fcntl.ioctl(fd, 0x125e, value, True)
        if struct.unpack('i', value)[0] != want:
            fail('host block device did not become ' + ('read-only' if read_only else 'writable'))
    finally:
        os.close(fd)


def host_connect(args):
    target = export_target(getattr(args, 'export_target', 'kernel'))
    requested = queue_geometry_request(args)
    poll_queues = poll_queues_request(args)
    writable = bool(getattr(args, 'writable', False))
    readiness_evidence = preflight(args.transport, False)
    m = admit_writable_manifest(manifest(Path(args.manifest)),
                                bool(getattr(args, 'writable', False)))
    hostnqn = nqn(args.hostnqn)
    addr = str(ipaddress.ip_address(args.address))
    if not 1 <= args.service <= 65535:
        fail('service out of range')
    before = controller_snapshot()
    if any(identity['nqn'] == m['nqn'] for identity in before.values()):
        fail('a controller for this NQN already exists; refusing to share')
    # The kernel binds each host ID to one NQN. Do not reuse the machine's
    # ambient host ID for a private experiment NQN or change /etc/nvme.
    hostid = str(uuid.uuid5(uuid.NAMESPACE_URL, hostnqn))
    common = ['-t', args.transport, '-a', addr, '-s', str(args.service),
              '-q', hostnqn, '-I', hostid]
    discovery = json.loads(run(['nvme', 'discover', *common, '-o', 'json', '--no-nbft']))
    if not discovery_has_endpoint(discovery, m['nqn'], args.transport, addr, args.service):
        fail('expected NQN absent from discovery')
    s = {'version': 1, 'kind': 'host', 'phase': 'connecting', 'manifest': args.manifest,
         'nqn': m['nqn'], 'uuid': m['uuid_string'], 'nsid': m['nsid'], 'hostnqn': hostnqn, 'hostid': hostid,
         'address': addr, 'service': args.service, 'transport': args.transport,
         'created_at_unix_ns': time.time_ns(), 'initiator_cache': 'O_DIRECT required by reader',
         'target': target, 'queue_geometry': {'requested': {
             'nr_io_queues': requested[0], 'queue_size': requested[1],
             **({'nr_poll_queues': poll_queues} if poll_queues else {})}}}
    s['preflight'] = readiness_evidence
    directory = new_state(args.state, s)
    try:
        poll_option = ['-P', str(poll_queues)] if poll_queues else []
        run(['nvme', 'connect', *common, '-n', m['nqn'], '-l', '0',
             '-i', str(requested[0]), '-Q', str(requested[1]), *poll_option])
        deadline = time.monotonic() + 20
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                fail('expected exactly one newly connected controller')
            current = controller_snapshot(timeout=min(5.0, remaining))
            matching = new_controller_matches(before, current, m['nqn'], args.transport, addr, args.service)
            if len(matching) == 1:
                break
            if len(matching) > 1 or time.monotonic() >= deadline:
                fail('expected exactly one newly connected controller')
            time.sleep(.1)
        s['controller'] = matching[0]
        s['controller_inode'] = current[matching[0]]['inode']
        s['controller_address'] = current[matching[0]]['address']
        save(directory, s)
        ctrl = SYS_NVME / s['controller']
        if current[matching[0]]['transport'] != args.transport:
            fail('controller transport mismatch')
        s['selected_transport'] = current[matching[0]]['transport']
        s['rdma_cm_path'] = 'connected' if args.transport == 'rdma' else 'not_applicable'
        # The kernel may clamp or ignore queue options; the geometry must read
        # back exactly, else the controller is not admitted.
        s['queue_geometry'] = verify_queue_geometry(ctrl, requested, poll_queues)
        save(directory, s)
        devctrl = DEV / s['controller']
        if target in ('kernel', 'kernel_direct'):
            want = 0 if writable else 1
            run(['nvme', 'set-feature', str(devctrl), '-f', '0x84', '-n', str(m['nsid']),
                 '-V', str(want)])
            feature = run(['nvme', 'get-feature', str(devctrl), '-f', '0x84', '-n', str(m['nsid'])])
            found = re.search(r'Current value\s*:\s*(0x[0-9a-f]+|[0-9]+)', feature, re.I)
            if not found or int(found.group(1), 0) != want:
                fail('namespace write protection readback failed: ' + feature.strip())
        # Stock SPDK has no feature 0x84 or NSATTR RO bit. Its explicit policy
        # requires separate authenticated owner RO-bdev admission before reads.
        ident = run(['nvme', 'id-ns', str(devctrl), '-n', str(m['nsid']), '-b'], binary=True)
        if len(ident) != 4096 or (target in ('kernel', 'kernel_direct')
                                  and bool(ident[99] & 1) != (not writable)):
            fail('identify namespace protection or response-length mismatch')
        flbas = (ident[26] & 15) | ((ident[26] & 0x60) >> 1)
        block_size = 1 << ident[128 + 4 * flbas + 2]
        if int.from_bytes(ident[:8], 'little') * block_size != m['image_len'] or block_size != m['block_size']:
            fail('namespace geometry mismatch')
        deadline = time.monotonic() + 20
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise InventoryTimeout('namespace not uniquely present in sysfs')
            namespaces = namespace_candidates(ctrl, m, timeout=min(5.0, remaining))
            if len(namespaces) == 1:
                break
            if len(namespaces) > 1:
                fail('namespace not uniquely present in sysfs')
            if time.monotonic() >= deadline:
                raise InventoryTimeout('namespace not uniquely present in sysfs')
            time.sleep(.1)
        ns = namespaces[0]
        # The block readonly flag is an independent initiator-side guard.
        device = DEV / ns.name
        if writable:
            ensure_host_writable(device)
        else:
            ensure_host_readonly(device)
        s['device'] = str(device); s['write_protected'] = not writable
        s['phase'] = 'writable' if writable else 'protected'
        s['verified_at_unix_ns'] = time.time_ns()
        save(directory, s)
        return s
    except BaseException:
        # A failed connect may nevertheless have created a controller.
        if not s.get('controller'):
            current = controller_snapshot()
            candidates = new_controller_matches(before, current, m['nqn'], args.transport, addr, args.service)
            if candidates:
                c = candidates[0]
                identity = current[c]
                s['controller'] = c
                s['controller_inode'] = identity['inode']
                s['controller_address'] = identity['address']
                save(directory, s); disconnect(s)
        else:
            disconnect(s)
        s['phase'] = 'disconnected'; save(directory, s)
        raise


def main():
    p = argparse.ArgumentParser(description=__doc__)
    commands = p.add_subparsers(dest='command', required=True)
    c = commands.add_parser('preflight')
    c.add_argument('--role', choices=('target', 'initiator'), required=True)
    c.add_argument('--transport', choices=('tcp', 'rdma'), required=True)
    for name in ('target-setup', 'host-connect'):
        c = commands.add_parser(name)
        c.add_argument('--manifest', required=True); c.add_argument('--state', required=True)
        c.add_argument('--transport', choices=('tcp', 'rdma'), default='tcp')
        c.add_argument('--address', required=True); c.add_argument('--service', type=int, default=4420)
        c.add_argument('--hostnqn', required=True)
        if name == 'target-setup':
            c.add_argument('--port-id', type=int, required=True)
            c.add_argument('--target-kind', choices=('kernel', 'kernel_direct'), default='kernel')
        else:
            c.add_argument('--export-target', type=json.loads, default=argparse.SUPPRESS)
            c.add_argument('--nr-io-queues', type=int, default=None,
                           help='I/O queue count (default 4; set together with --queue-size); sysfs readback must match')
            c.add_argument('--queue-size', type=int, default=None,
                           help='I/O queue depth (default 128; set together with --nr-io-queues); sysfs readback must match')
            c.add_argument('--nr-poll-queues', type=int, default=0,
                           help='poll queue count (0..4; default 0; readback queue_count must include it)')
    for name in ('target-cleanup', 'host-disconnect'):
        c = commands.add_parser(name); c.add_argument('--state', required=True)
        if name == 'target-cleanup':
            c.add_argument('--readers-drained', action='store_true', required=True,
                           help='attest all initiators and readers have been quiesced and disconnected')
    a = p.parse_args()
    if a.command == 'preflight':
        result = readiness(a.transport, a.role == 'target')
        print(json.dumps(result, sort_keys=True))
        if not result['ready']:
            sys.exit(1)
        return
    if a.command == 'target-setup':
        result = target_setup(a)
    elif a.command == 'host-connect':
        result = host_connect(a)
    elif a.command == 'target-cleanup':
        d, result = load_state(a.state, 'target'); target_cleanup(d, result)
    else:
        d, result = load_state(a.state, 'host')
        if result.get('phase') != 'disconnected':
            disconnect(result); result['phase'] = 'disconnected'; save(d, result)
    print(json.dumps(result, sort_keys=True))


if __name__ == '__main__':
    try:
        main()
    except (OSError, ValueError, KeyError, subprocess.SubprocessError) as exc:
        print('nvmeof: ' + str(exc), file=sys.stderr)
        sys.exit(1)
