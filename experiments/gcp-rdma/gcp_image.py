"""Review-bound admission of an exact image and two immutable hardware proofs.

The pinned receipt and evidence references are a human review boundary, not a
cryptographic attestation: a branch editor can approve fabricated evidence.
"""
import ast
import hashlib
import json
import math
from pathlib import Path
import re

import gcp_runtime
_HEX = re.compile(r'^[0-9a-f]{64}$')
_IMAGE = re.compile(r'^projects/([a-z][a-z0-9-]{4,61}[a-z0-9])/global/images/([a-z][a-z0-9-]{0,61}[a-z0-9])$')
_FAMILIES = frozenset({'GLIBC', 'GLIBCXX', 'CXXABI', 'OPENSSL'})
FOCUSED_PROOFS = ('guest_runtime', 'runtime_abi', 'scratch_nvme_cli', 'io_uring',
                  'nvme_modules', 'libfabric_verbs', 'rdma_read_send', 'monitoring_images')

# The launch rehearsal cannot reproduce these cloud boundaries on one laptop.
# Each must be declared absent, with its substitute and the static gate that
# checks it, in every rehearsal diagnostic. The list is exact: an extra or
# missing key refuses admission, so a rehearsal record can never be mistaken
# for a full image qualification.
REHEARSAL_GAPS = (
    'image_boot',        # no captured custom image and no GCE boot
    'gce_placement',     # no real collocated placement policy
    'irdma_nic',         # soft-RoCE rxe0 on a scoped dummy link
    'local_ssd',         # a host filesystem directory, no GCE local SSD
    'docker_memlock',    # no systemd-managed Docker service
    'systemd',           # local process supervisor instead of transient units
    'ciq_irdma_rpm',     # the CIQ IRDMA RPM is not installed
    'nvmet_fix',         # the local patched nvmet build, not the cloud candidate
    'trace_ring',        # the host boot has no trace_buf_size reservation
    'cgroup_accounting', # no systemd slice cgroup per guest
)
REHEARSAL_SCHEMA = 1
# A one-host native-twin rehearsal cannot mint the two-guest pair evidence a
# physical image receipt requires. This profile admits a declared, pinned
# document that binds the image and the sealed package, carries no evidence and
# is never admissible as a cloud receipt.
SOLO_REHEARSAL_PROFILE = 'rehearsal-solo'
# The static gate each declared gap must have passed. The rehearsal driver
# writes the gate results beside the run; a record naming any other gate, or a
# gate that did not pass, is refused.
REHEARSAL_GATES = {
    'image_boot': 'gate_image_boot',
    'gce_placement': 'gate_gce_placement',
    'irdma_nic': 'gate_irdma_nic',
    'local_ssd': 'gate_local_ssd',
    'docker_memlock': 'gate_docker_memlock',
    'systemd': 'gate_systemd',
    'ciq_irdma_rpm': 'gate_ciq_irdma_rpm',
    'nvmet_fix': 'gate_nvmet_fix',
    'trace_ring': 'gate_trace_ring',
    'cgroup_accounting': 'gate_cgroup_accounting',
}
REHEARSAL_SUBSTITUTES = {
    'image_boot': 'fake GCE image describe with a rehearsal numeric ID; no boot',
    'gce_placement': 'fake collocated maxDistance=3 placement policy',
    'irdma_nic': 'rdma_rxe rxe0 on one scoped dummy link',
    'local_ssd': 'a host filesystem directory on the rehearsal data root',
    'docker_memlock': 'recorded infinity; no systemd-managed Docker service',
    'systemd': 'local process supervisor shim for transient units',
    'ciq_irdma_rpm': 'host rpm inventory without kmod-idpf-irdma',
    'nvmet_fix': 'local patched nvmet build',
    'trace_ring': 'tracefs ring qualification recorded unavailable; no boot parameter',
    'cgroup_accounting': 'process IO from /proc; no per-unit systemd cgroup',
}


def rehearsal_annotation(nvmet_srcversion):
    """The one gap declaration every rehearsal diagnostic must carry."""
    if not isinstance(nvmet_srcversion, str) or not nvmet_srcversion:
        raise ValueError('a rehearsal nvmet srcversion is required')
    gaps = {}
    for name in REHEARSAL_GAPS:
        substitute = REHEARSAL_SUBSTITUTES[name]
        if name == 'nvmet_fix':
            substitute = substitute + ' ' + nvmet_srcversion
        gaps[name] = {'reproduced': False, 'substitute': substitute,
                      'gate': REHEARSAL_GATES[name]}
    return {'schema_version': REHEARSAL_SCHEMA, 'gaps': gaps}


def required_containers(*, focused=False):
    if focused:
        root = Path(__file__).resolve().parent.parent / 'kv-comparison'
        monitoring = json.loads((root / 'observability' / 'images.lock.json').read_text())['images']
        return {entry['image'] for entry in monitoring.values()}
    root = Path(__file__).resolve().parent.parent / 'kv-comparison'
    tree = ast.parse((root / 'local.py').read_text())
    assignments = [node for node in tree.body if isinstance(node, ast.Assign)
                   and any(isinstance(target, ast.Name) and target.id == 'IMAGES' for target in node.targets)]
    if len(assignments) != 1:
        raise ValueError('comparison image inventory is ambiguous')
    comparison = ast.literal_eval(assignments[0].value)
    monitoring = json.loads((root / 'observability' / 'images.lock.json').read_text())['images']
    return set(comparison.values()) | {entry['image'] for entry in monitoring.values()}


def recipe_hashes():
    root = Path(__file__).resolve().parent
    return {name + '_sha256': hashlib.sha256((root / filename).read_bytes()).hexdigest()
            for name, filename in (('prepare', 'gcp_image_prepare.py'), ('qualify', 'gcp_image_qualify.py'), ('scratch', 'gcp_worker.py'))}


def _digest(value, field):
    if not isinstance(value, str) or not _HEX.fullmatch(value):
        raise ValueError(f'invalid {field} SHA-256')
    return value


def _load(api, ref, bucket, limit):
    if not isinstance(ref, dict) or set(ref) != {'bucket', 'object', 'generation', 'sha256'}:
        raise ValueError('qualification object reference requires bucket, object, generation, sha256')
    if ref['bucket'] != bucket or not isinstance(ref['object'], str) or not ref['object'] or ref['object'].startswith('/'):
        raise ValueError('qualification object is outside the configured bucket')
    if not isinstance(ref['generation'], str) or not re.fullmatch(r'[1-9][0-9]*', ref['generation']):
        raise ValueError('qualification generation must be a positive decimal string')
    expected = _digest(ref['sha256'], 'object')
    data = api.objects(bucket).get(ref['object'], generation=ref['generation'], max_bytes=limit)
    if hashlib.sha256(data).hexdigest() != expected:
        raise ValueError('qualification object digest mismatch')
    try:
        value = json.loads(data)
    except (ValueError, UnicodeDecodeError) as exc:
        raise ValueError('invalid qualification JSON') from exc
    if not isinstance(value, dict):
        raise ValueError('qualification JSON must be an object')
    return value


def canonical_image_digest(value):
    if not isinstance(value, str) or '@sha256:' not in value:
        raise ValueError('image reference must contain a digest')
    name, digest = value.rsplit('@sha256:', 1)
    _digest(digest, 'image')
    last_slash = name.rfind('/')
    colon = name.rfind(':')
    if colon > last_slash:
        name = name[:colon]
    parts = name.split('/')
    if not parts or any(not part for part in parts):
        raise ValueError('invalid image repository')
    if len(parts) == 1:
        parts = ['docker.io', 'library', parts[0]]
    elif '.' not in parts[0] and ':' not in parts[0] and parts[0] != 'localhost':
        parts.insert(0, 'docker.io')
    if parts[0] in ('index.docker.io', 'registry-1.docker.io'):
        parts[0] = 'docker.io'
    if parts[0] == 'docker.io' and len(parts) == 2:
        parts.insert(1, 'library')
    return '/'.join(parts), digest


def _versions(value):
    if not isinstance(value, dict) or set(value) != _FAMILIES:
        raise ValueError('four explicit ABI version families required')
    for family, versions in value.items():
        if not isinstance(versions, list) or any(not isinstance(v, str) or not re.fullmatch(r'\d+(?:\.\d+)+', v) for v in versions) or len(set(versions)) != len(versions):
            raise ValueError(f'invalid {family} ABI version list')
    return value


def _linkage(proof):
    if not isinstance(proof, dict) or not isinstance(proof.get('ldd'), str) or not proof['ldd'].strip() or 'not found' in proof['ldd']:
        raise ValueError('nonempty resolved ELF linkage evidence required')
    resolved = proof.get('resolved')
    if not isinstance(resolved, dict) or not resolved:
        raise ValueError('resolved ELF library identities required')
    for path, elf in resolved.items():
        if not isinstance(path, str) or not path.startswith('/') or not isinstance(elf, dict) or not isinstance(elf.get('identity'), dict):
            raise ValueError('invalid resolved ELF identity')
        _digest(elf['identity'].get('sha256'), 'ELF library')
        if elf.get('soname') is not None and (not isinstance(elf['soname'], str) or not elf['soname'] or '/' in elf['soname']):
            raise ValueError('invalid ELF SONAME')
        _versions(elf.get('version_definitions'))
    return resolved


def _abi(abi):
    if not isinstance(abi, dict) or set(abi) != {'needed', 'version_requirements'}:
        raise ValueError('ABI requires needed SONAMEs and version requirements')
    needed = abi['needed']
    if not isinstance(needed, list) or not needed or any(not isinstance(name, str) or not name or '/' in name for name in needed) or len(set(needed)) != len(needed):
        raise ValueError('invalid ABI SONAME requirements')
    return set(needed), _versions(abi['version_requirements'])


def _envelope(record):
    package = record['outputs']['package']
    _, baseline_versions = _abi(package.get('abi'))
    sonames = set()
    versions = {family: set(baseline_versions[family]) for family in _FAMILIES}
    proofs = [package['linkage'], *package.get('valkey_runtime_linkage', {}).values()]
    if 'spdk' in package:
        proofs.append(package['spdk_runtime_linkage'])
    for proof in proofs:
        for elf in _linkage(proof).values():
            if elf.get('soname'):
                sonames.add(elf['soname'])
            for family, definitions in _versions(elf['version_definitions']).items():
                versions[family].update(definitions)
    if not sonames:
        raise ValueError('baseline has no resolved library SONAMEs')
    return sonames, versions


def admit_abi(qualification, abi):
    """Check SONAMEs and four version families, not full symbol ABI or hardware execution."""
    needed, required = _abi(abi)
    records = qualification.get('_records') if isinstance(qualification, dict) else None
    if isinstance(qualification, dict) and qualification.get('qualification_profile') == SOLO_REHEARSAL_PROFILE:
        # A solo rehearsal carries no physical guest record. The sealed package
        # admission and the guest's own runtime resolution are the only ABI
        # proofs; the profile can never qualify a cloud image.
        if records != []:
            raise ValueError('solo rehearsal qualification carries no guest records')
        return
    if not isinstance(records, list) or len(records) != 2:
        raise ValueError('validated physical qualification records required')
    envelopes = [_envelope(record) for record in records]
    if envelopes[0] != envelopes[1]:
        raise ValueError('qualified guest ABI envelopes differ')
    sonames, versions = envelopes[0]
    if needed - sonames:
        raise ValueError('required SONAMEs absent from qualified guest: ' + ', '.join(sorted(needed - sonames)))
    for family in _FAMILIES:
        missing = set(required[family]) - versions[family]
        if missing:
            raise ValueError(f'{family} versions absent from qualified guest: ' + ', '.join(sorted(missing)))


def rehearsal_gap_problems(gaps):
    """Every reason a declared gap map is not the exact rehearsal declaration."""
    if not isinstance(gaps, dict) or set(gaps) != set(REHEARSAL_GAPS):
        return ['rehearsal gaps must name exactly: ' + ', '.join(sorted(REHEARSAL_GAPS))]
    problems = []
    for name in REHEARSAL_GAPS:
        gap = gaps[name]
        if (not isinstance(gap, dict) or set(gap) != {'reproduced', 'substitute', 'gate'}
                or gap.get('reproduced') is not False
                or not isinstance(gap.get('substitute'), str) or not gap['substitute'].strip()
                or gap.get('gate') != REHEARSAL_GATES[name]
                or len(gap['substitute']) > 512):
            problems.append('rehearsal gap ' + name + ' is not declared absent with substitute and gate')
    return problems


def rehearsal_annotation_problems(record):
    """Return every reason a rehearsal record is not fully declared.

    A rehearsal record is admitted only with one annotation that names exactly
    ``REHEARSAL_GAPS``, each marked not reproduced, with a nonempty substitute
    and a known static-gate name. The surviving real checks are then the same
    `validate_pair` checks the cloud uses, so a rehearsal can never hide a
    missing reproducible proof behind its cloud-boundary declaration.
    """
    annotation = record.get('rehearsal') if isinstance(record, dict) else None
    if (not isinstance(annotation, dict) or set(annotation) != {'schema_version', 'gaps'}
            or annotation.get('schema_version') != REHEARSAL_SCHEMA):
        return ['rehearsal annotation requires schema_version and gaps']
    return rehearsal_gap_problems(annotation.get('gaps'))


def validate_pair(records, image, runtime_sha, service_account, *, qualification_profile='full'):
    """Validate two reciprocal real-command records, not a pass/fail checklist."""
    _digest(runtime_sha, 'runtime manifest')
    if qualification_profile not in ('full', 'focused', 'rehearsal'):
        raise ValueError('unknown qualification profile')
    if not isinstance(records, list) or len(records) != 2:
        raise ValueError('two guest diagnostics are required')
    if qualification_profile == 'rehearsal':
        problems = [problem for record in records for problem in rehearsal_annotation_problems(record)]
        if problems:
            raise ValueError(problems[0])
        annotations = [record['rehearsal'] for record in records]
        if annotations[0] != annotations[1]:
            raise ValueError('rehearsal gap declarations differ between guests')
    for record in records:
        if not isinstance(record, dict) or record.get('kind') != 'guest-diagnostic' or record.get('image') != image:
            raise ValueError('guest evidence does not bind the exact image')
        if qualification_profile == 'focused':
            if record.get('qualification_proofs') != list(FOCUSED_PROOFS):
                raise ValueError('focused qualification proof list mismatch')
        elif 'qualification_proofs' in record:
            raise ValueError('focused proof cannot qualify a full campaign')
        if record.get('recipes') != recipe_hashes() or record.get('service_account') != service_account:
            raise ValueError('guest evidence recipe or workload identity mismatch')
        for key in ('instance_id', 'peer_instance_id'):
            if not isinstance(record.get(key), str) or not record[key].isdigit():
                raise ValueError('numeric instance identities required')
        if record['instance_id'] == record['peer_instance_id']:
            raise ValueError('physical peer must be distinct')
        if not isinstance(record.get('scratch_devices'), dict) or not record['scratch_devices']:
            raise ValueError('API-identified scratch disks required')
        device = record.get('rdma_device')
        if not isinstance(device, str) or not re.fullmatch(r'[A-Za-z0-9_]+', device):
            raise ValueError('physical RDMA device identity missing')
        outputs = record.get('outputs')
        if not isinstance(outputs, dict) or outputs.get('io_uring') != 'io_uring_setup(2) succeeded':
            raise ValueError('successful io_uring syscall evidence required')
        guest = outputs.get('guest_runtime')
        if (not isinstance(guest, dict) or guest.get('executable') != gcp_runtime.GUEST_PYTHON
                or guest.get('yaml') != '6.0.2'
                or not isinstance(guest.get('python'), str)
                or not guest['python'].startswith(('3.11.', '3.12.', '3.13.', '3.14.'))
                or type(guest.get('nofile_soft')) is not int or type(guest.get('nofile_hard')) is not int
                or (guest['nofile_hard'] != -1 and guest['nofile_hard'] < 524288)):
            raise ValueError('canonical guest Python, PyYAML and NOFILE hard-limit evidence required')
        memlock = outputs.get('memlock')
        if not isinstance(memlock, dict) or memlock.get('soft') != 'infinity' or memlock.get('hard') != 'infinity' or memlock.get('docker') not in ('infinity', '18446744073709551615'):
            raise ValueError('unlimited workload and Docker locked memory evidence required')
        fio = outputs.get('io_uring_workload')
        jobs = fio.get('jobs') if isinstance(fio, dict) else None
        if not isinstance(jobs, list) or len(jobs) != 1 or jobs[0].get('error') != 0 or jobs[0].get('read', {}).get('io_bytes', 0) <= 0:
            raise ValueError('successful io_uring workload evidence required')
        ioctls = outputs.get('nvme_ioctl')
        if not isinstance(ioctls, dict) or set(ioctls) != set(record['scratch_devices']) or any(not isinstance(text, str) or not text for text in ioctls.values()):
            raise ValueError('scratch NVMe ioctl evidence required')
        package = outputs.get('package')
        if not isinstance(package, dict) or package.get('manifest_sha256') != runtime_sha or package.get('runtime_checked') is not True:
            raise ValueError('sealed runtime linkage evidence mismatch')
        resolved = _linkage(package.get('linkage'))
        valkey_linkage = package.get('valkey_runtime_linkage')
        needs_valkey = qualification_profile == 'full' or package.get('build_profile') == 'focused_valkey'
        if qualification_profile == 'focused':
            if package.get('build_profile') not in ('focused', 'focused_valkey'):
                raise ValueError('focused qualification requires the focused package')
            if not needs_valkey and (valkey_linkage is not None or 'valkey' in outputs):
                raise ValueError('focused qualification must not contain Valkey proof')
        if needs_valkey:
            if not isinstance(valkey_linkage, dict) or set(valkey_linkage) != {'valkey-server', 'valkey-cli', 'valkey-benchmark'}:
                raise ValueError('server, CLI and native benchmark Valkey linkage records required')
            for linkage in valkey_linkage.values():
                _linkage(linkage)
        if 'spdk' in package:
            _linkage(package.get('spdk_runtime_linkage'))
        fabric_path = package.get('fabric_library')
        has_fdb = any(Path(path).name.startswith('libfdb_c.so') for path in resolved)
        if (not isinstance(fabric_path, str) or fabric_path not in resolved
                or has_fdb is (qualification_profile == 'focused')):
            raise ValueError('benchmark FDB and libfabric linkage differs from profile')
        fabric_sha = _digest(outputs.get('libfabric_sha256'), 'libfabric')
        if resolved[fabric_path]['identity']['sha256'] != fabric_sha:
            raise ValueError('linked libfabric digest mismatch')
        fi_ldd = outputs.get('fi_info_ldd')
        if not isinstance(fi_ldd, str) or 'libfabric.so' not in fi_ldd or 'not found' in fi_ldd or outputs.get('fi_info_fabric') != fabric_path:
            raise ValueError('fi_info must use the benchmark libfabric')
        if type(outputs.get('libfabric_api_version')) is not int or outputs['libfabric_api_version'] <= 0:
            raise ValueError('actual libfabric API version evidence required')
        installed = outputs.get('installed_rpms')
        if not isinstance(installed, list) or not all(isinstance(x, str) for x in installed) or not any(x.startswith('kmod-idpf-irdma-') for x in installed):
            raise ValueError('installed driver NEVRA evidence missing')
        if not isinstance(outputs.get('kernel'), str) or not outputs['kernel']:
            raise ValueError('kernel identity missing')
        if not re.search(r'\b2\.6\.0\b', str(outputs.get('libfabric_version', ''))):
            raise ValueError('libfabric 2.6.0 evidence missing')
        providers = outputs.get('providers', {})
        if not isinstance(providers, dict) or not all(isinstance(providers.get(p), str) and p + ';ofi_rxm' in providers[p] for p in ('verbs', 'tcp')):
            raise ValueError('verbs/RxM and TCP/RxM provider evidence required')
        if not re.search(r'\blink\s+' + re.escape(device) + r'/', str(outputs.get('rdma_links', ''))):
            raise ValueError('RDMA link evidence missing')
        modules = outputs.get('nvme_modules', {})
        if not isinstance(modules, dict) or any(not isinstance(modules.get(x), str) or not modules[x] for x in ('irdma', 'idpf', 'rdma_cm', 'nvme', 'nvme_rdma', 'nvmet_rdma')):
            raise ValueError('required kernel modules missing')
        if qualification_profile == 'focused' and any(
                not isinstance(modules.get(x), str) or not modules[x]
                for x in ('nvmet', 'nvme_fabrics')):
            raise ValueError('focused NVMe target modules missing')
        if not str(outputs.get('openssl', '')).startswith('OpenSSL 3.') or not str(outputs.get('python', '')).startswith(('3.11.', '3.12.', '3.13.', '3.14.')):
            raise ValueError('Python/OpenSSL runtime evidence invalid')
        containers = outputs.get('containers')
        if not isinstance(containers, dict) or set(containers) != required_containers(focused=qualification_profile == 'focused'):
            raise ValueError('container inventory differs from reviewed pins')
        for reference, inspected in containers.items():
            if not isinstance(inspected, list) or len(inspected) != 1 or not isinstance(inspected[0], dict):
                raise ValueError('container inspection missing')
            digests = inspected[0].get('RepoDigests')
            if not isinstance(digests, list) or not any(canonical_image_digest(item) == canonical_image_digest(reference) for item in digests):
                raise ValueError('container digest inspection does not match reference')
        for op, port in (('read', '18515'), ('send', '18516')):
            commands = outputs.get('rdma_commands')
            expected = ['ib_' + op + '_lat', '-R', '-d', device, '-p', port, '-s', '1024', '-n', '1000', record.get('peer')]
            if not isinstance(commands, dict) or commands.get(op) != expected:
                raise ValueError('perftest must use the pinned RDMA-CM command')
            output = outputs.get('rdma_' + op)
            if not isinstance(output, str) or '#bytes #iterations' not in output or not re.search(r'rdma_cm QPs\s*:\s*ON', output, re.I):
                raise ValueError('perftest RDMA-CM transfer results missing')
            rows = [line.split() for line in output.splitlines() if re.match(r'^\s*1024\s+1000\s+', line)]
            if len(rows) != 1 or len(rows[0]) != 9:
                raise ValueError('perftest latency result shape invalid')
            try:
                values = [float(value) for value in rows[0][2:]]
            except ValueError as exc:
                raise ValueError('perftest latency result invalid') from exc
            if not all(math.isfinite(value) for value in values) or any(value <= 0 for index, value in enumerate(values) if index != 4) or values[4] < 0:
                raise ValueError('perftest latency values must be finite and positive')
        if needs_valkey:
            valkey = outputs.get('valkey', {})
            if not isinstance(valkey, dict) or valkey.get('endpoint') != str(record.get('peer')) + ':6380' or valkey.get('set') != 'OK' or valkey.get('del') != '1' or not re.fullmatch(r'[0-9a-f]{32}', str(valkey.get('value', ''))) or valkey.get('get') != valkey['value']:
                raise ValueError('Valkey RDMA SET/GET/DEL evidence invalid')
    if records[0]['instance_id'] != records[1]['peer_instance_id'] or records[1]['instance_id'] != records[0]['peer_instance_id']:
        raise ValueError('guest hardware proofs must be reciprocal')
    if records[0].get('local_rdma') != records[1].get('peer') or records[1].get('local_rdma') != records[0].get('peer') or records[0].get('local_rdma') == records[1].get('local_rdma'):
        raise ValueError('physical peer addresses must be reciprocal')
    for field in ('kernel', 'installed_rpms', 'libfabric_sha256', 'libfabric_version'):
        if records[0]['outputs'][field] != records[1]['outputs'][field]:
            raise ValueError(f'qualification guests differ in {field}')
    packages = [record['outputs']['package'] for record in records]
    if qualification_profile == 'focused' and packages[0]['build_profile'] != packages[1]['build_profile']:
        raise ValueError('qualification guests differ in focused build profile')
    if _envelope(records[0]) != _envelope(records[1]):
        raise ValueError('qualified guest ABI envelopes differ')



def admit_nvme_transports(qualification, backends, *, live=False):
    """Require both physical image guests to evidence each selected NVMe transport.

    RDMA-CM perftest in validate_pair proves the underlying peer fabric, not
    NVMe target discovery or I/O; those must still succeed during the campaign.
    """
    required = set()
    for backend, modules in (
        ('tidehunter_nvme_rdma', ('nvmet', 'nvme_fabrics', 'rdma_cm', 'nvme_rdma', 'nvmet_rdma')),
        ('tidehunter_nvme_tcp', ('nvmet', 'nvme_fabrics', 'nvme_tcp', 'nvmet_tcp')),
    ):
        if backend in backends:
            required.update(modules)
    if live and required:
        # The live target privately commissions namespace geometry over loopback TCP.
        required.update(('nvme_tcp', 'nvmet_tcp'))
    if not required:
        return
    records = qualification.get('_records')
    if not isinstance(records, list) or len(records) != 2:
        raise ValueError('validated image guest records required for NVMe')
    for record in records:
        modules = record.get('outputs', {}).get('nvme_modules', {})
        if not isinstance(modules, dict) or any(
                not isinstance(modules.get(name), str) or not modules[name].strip()
                for name in required):
            raise ValueError('qualified image lacks selected NVMe transport modules')


def admit_spdk_scope(spec, identity):
    if spec.get('spdk_comparison') and spec.get('mode') in ('standard-with-live-nvmeof', 'focused'):
        if (not isinstance(identity, dict)
                or identity.get('target_scope') != 'file_aio_direct_live_and_sealed'
                or identity.get('source_patch_sha256') != 'ba21692d7ac70190a505a7b94dc749c8f544d6eef8632a38980f4acf5e987373'):
            label = 'live SPDK' if spec['mode'] == 'standard-with-live-nvmeof' else 'focused SPDK'
            raise ValueError(label + ' requires the reviewed writable target and namespace-drain patch')


def admit_spdk(qualification, spec):
    """Require the selected SPDK package and runtime linker proof on both guests."""
    if not spec.get('spdk_comparison'):
        return
    records = qualification.get('_records')
    if not isinstance(records, list) or len(records) != 2:
        raise ValueError('validated image guest records required for SPDK')
    identities = []
    for record in records:
        package = record.get('outputs', {}).get('package', {})
        identity = package.get('spdk')
        if not isinstance(identity, dict) or not identity:
            raise ValueError('qualified image lacks SPDK package evidence')
        admit_spdk_scope(spec, identity)
        _linkage(package.get('spdk_runtime_linkage'))
        identities.append(identity)
    if identities[0] != identities[1]:
        raise ValueError('qualified image guests differ in SPDK package identity')


def admit_image(api, config, image_info):
    ref = config.get('image_qualification')
    if not ref:
        raise ValueError('image qualification is not configured')
    image = config.get('image', '')
    match = _IMAGE.fullmatch(image)
    if not match or match.group(1) != config.get('project_id'):
        raise ValueError('qualification requires a custom image in the configured project')
    image_id = str(image_info.get('id', ''))
    if image_info.get('status') != 'READY' or not image_id.isdigit():
        raise ValueError('image is not READY with a numeric ID')
    link = image_info.get('selfLink', '')
    if not isinstance(link, str) or not link.endswith('/' + image):
        raise ValueError('fetched image identity does not match configured path')
    receipt = _load(api, ref, config.get('bucket'), 1024 * 1024)
    identity = {'path': image, 'id': image_id}
    profile = config.get('qualification_profile', 'full')
    if profile not in ('full', 'focused', 'rehearsal', SOLO_REHEARSAL_PROFILE):
        raise ValueError('unknown qualification profile')
    if profile == 'focused':
        if (receipt.get('qualification_profile') != 'focused'
                or receipt.get('qualification_proofs') != list(FOCUSED_PROOFS)):
            raise ValueError('focused receipt proof list mismatch')
    elif profile == 'rehearsal':
        if (receipt.get('qualification_profile') != 'rehearsal'
                or not isinstance(receipt.get('rehearsal_gaps'), dict)
                or set(receipt['rehearsal_gaps']) != set(REHEARSAL_GAPS)):
            raise ValueError('rehearsal receipt proof list mismatch')
    elif profile == SOLO_REHEARSAL_PROFILE:
        import gcp_api
        if gcp_api.rehearsal_api() is None:
            # The document carries no image evidence; it is admissible only
            # inside the explicit local control plane, never in a cloud launch.
            raise ValueError('solo rehearsal qualification requires ' + gcp_api.REHEARSAL_API)
        if (receipt.get('qualification_profile') != SOLO_REHEARSAL_PROFILE
                or receipt.get('admissible_as_cloud_receipt') is not False
                or receipt.get('cloud_receipt') is not False
                or receipt.get('admission') != 'not_attempted'
                or receipt.get('evidence') != []
                or not isinstance(receipt.get('reason'), str)
                or not receipt['reason'].strip()):
            raise ValueError('solo rehearsal receipt declaration mismatch')
        problems = rehearsal_gap_problems(receipt.get('rehearsal_gaps'))
        if problems:
            raise ValueError(problems[0])
    elif 'qualification_profile' in receipt or 'qualification_proofs' in receipt:
        raise ValueError('focused receipt cannot qualify a full campaign')
    if receipt.get('schema_version') != 1 or receipt.get('image') != identity:
        raise ValueError('qualification does not bind this exact image and numeric ID')
    if receipt.get('recipes') != recipe_hashes():
        raise ValueError('qualification recipe hashes do not match reviewed code')
    if profile == SOLO_REHEARSAL_PROFILE:
        _digest(receipt.get('runtime_sha256'), 'runtime manifest')
        return {**receipt, '_records': []}
    evidence = receipt.get('evidence')
    if not isinstance(evidence, list) or len(evidence) != 2:
        raise ValueError('two generation-pinned hardware evidence objects required')
    records = [_load(api, item, config['bucket'], 16 * 1024 * 1024) for item in evidence]
    validate_pair(records, identity, receipt.get('runtime_sha256'), config.get('service_account'),
                  qualification_profile=profile)
    return {**receipt, '_records': records}
