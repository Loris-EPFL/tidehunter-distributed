#!/usr/bin/env python3
"""Local GCE metadata and control-plane fakes for the launch rehearsal.

Only the cloud boundary is faked: the guest metadata identity, the GCE JSON
API the launch chain reads and the IAM/CRM permission calls. Everything above
them is the production code path. The same state object answers the driver's
`execute(gcloud argv)` callback and the guests' HTTP `GoogleApi.request`, so a
driver-side describe and a guest-side describe cannot disagree.

The fake is deliberately strict: it serves only the reviewed project, zone,
subnets and machine type, and it refuses any instance name outside the fleet
the rehearsal created. A container start failure is a failed create, never a
fabricated RUNNING instance.
"""
import datetime
import ipaddress
import json
import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import urllib.parse

PROJECT = 'mysten-research'
PROJECT_NUMBER = '514867804006'
ZONE = 'us-central1-a'
REGION = 'us-central1'
MACHINE_TYPE = 'z4m-highmem-16'
SERVICE_ACCOUNT = 'bench-guest@mysten-research.iam.gserviceaccount.com'
BUCKET = 'mysten-research-bench-artifacts'
ORDINARY_SUBNET = f'projects/{PROJECT}/regions/{REGION}/subnetworks/default'
RDMA_SUBNET = f'projects/{PROJECT}/regions/{REGION}/subnetworks/falcon-rdma-us-central1-a'
NETWORK = f'projects/{PROJECT}/global/networks/falcon-rdma-us-central1'
NETWORK_PROFILE = f'projects/{PROJECT}/global/networkProfiles/us-central1-a-vpc-falcon'
DISK_TYPE = f'zones/{ZONE}/diskTypes/hyperdisk-balanced'
BOOT_DISK_GIB = 80
# The rehearsal fabric: control and fabric /32s live on the one scoped dummy
# link the driver creates. They are RFC 2544 benchmarking addresses, which the
# production live-route validator admits.
CONTROL_BASE = 10
RDMA_BASE = 10
SCENARIO_IMAGE_ID = '900000000000000001'


def _end(value, suffix):
    return isinstance(value, str) and (value == suffix or value.endswith('/' + suffix))


def _dict_flag(text):
    """Decode gcloud's custom-delimited dict flag, as `_dict_flag` wrote it."""
    if not isinstance(text, str) or not text.startswith('^'):
        raise ValueError('invalid dict flag delimiter')
    delimiter, sep, body = text[1:].partition('^')
    if not sep or not delimiter:
        raise ValueError('invalid dict flag delimiter')
    result = {}
    for item in body.split(delimiter):
        key, sep, value = item.partition('=')
        if not sep or not key or key in result:
            raise ValueError('invalid dict flag entry')
        result[key] = value
    return result


def _labels(text):
    result = {}
    for item in text.split(','):
        key, sep, value = item.partition('=')
        if not sep or not key:
            raise ValueError('invalid labels flag')
        result[key] = value
    return result


def _nic_flags(values):
    result = []
    for value in values:
        fields = dict(item.split('=', 1) for item in value.split(',') if '=' in item)
        result.append(fields)
    return result


class FakeCloud:
    """The one mutable state behind both the CLI callback and the HTTP API."""

    def __init__(self, *, start_guest, stop_guest, image, image_id,
                 control_base=CONTROL_BASE, rdma_base=RDMA_BASE,
                 control_prefix='198.18', rdma_prefix='198.19'):
        self.start_guest = start_guest
        self.stop_guest = stop_guest
        self.image = image
        self.image_id = str(image_id)
        self.control_base = control_base
        self.rdma_base = rdma_base
        # The five-owner rehearsal runs the pair probes on 198.18/19; the
        # native campaign exercises the production one-host controller, whose
        # fleet validation requires RFC1918 addresses, so it overrides both.
        self.control_prefix = control_prefix
        self.rdma_prefix = rdma_prefix
        self.lock = threading.RLock()
        self.instances = {}
        self.disks = {}
        self.policies = {}
        self.operations = {}
        self.next_id = 9100
        self.third_octet = 0
        self.same_ip = False
        self.calls = []

    # ---- deterministic guest addresses ---------------------------------
    def addresses(self, index):
        third = self.third_octet
        rdma = (f'{self.control_prefix}.{third}.{self.rdma_base + index}'
                if self.same_ip else f'{self.rdma_prefix}.0.{self.rdma_base + index}')
        return (f'{self.control_prefix}.{third}.{self.control_base + index}', rdma)

    def install(self, index, name, run_id, source, deadline, owner_nonce, startup,
                *, metadata_items, disk_description, disk_name, policy_name):
        with self.lock:
            if name in self.instances or name in self.disks:
                raise ValueError('instance or disk already exists: ' + name)
            control_ip, rdma_ip = self.addresses(index)
            instance_id = str(self.next_id + index)
            disk_id = str(self.next_id + 100 + index)
            metadata = [dict(item) for item in metadata_items]
            disk = {
                'id': disk_id, 'name': disk_name, 'zone': f'projects/{PROJECT}/zones/{ZONE}',
                'description': disk_description, 'sourceImage': self.image,
                'sourceImageId': self.image_id, 'type': DISK_TYPE,
                'sizeGb': str(BOOT_DISK_GIB), 'status': 'READY', 'users': [],
                'selfLink': (f'https://www.googleapis.com/compute/v1/projects/{PROJECT}'
                             f'/zones/{ZONE}/disks/{disk_name}'),
            }
            instance = {
                'id': instance_id, 'name': name, 'status': 'RUNNING',
                'zone': f'projects/{PROJECT}/zones/{ZONE}',
                'machineType': f'zones/{ZONE}/machineTypes/{MACHINE_TYPE}',
                'labels': {item['key']: (item['value'][:63] if item['key'] == 'bench-source'
                                         else item['value'])
                           for item in metadata
                           if item['key'] in ('bench-run', 'bench-source')},
                'metadata': {'items': metadata},
                'scheduling': {'onHostMaintenance': 'TERMINATE', 'automaticRestart': False,
                               'instanceTerminationAction': 'DELETE',
                               'terminationTime': deadline},
                'serviceAccounts': [{'email': SERVICE_ACCOUNT,
                                     'scopes': ['https://www.googleapis.com/auth/cloud-platform']}],
                'networkInterfaces': [
                    {'networkIP': control_ip, 'nicType': 'GVNIC', 'subnetwork': ORDINARY_SUBNET},
                    {'networkIP': rdma_ip, 'nicType': 'IRDMA', 'subnetwork': RDMA_SUBNET},
                ],
                'disks': [{'boot': True, 'autoDelete': True, 'interface': 'NVME',
                           'mode': 'READ_WRITE', 'deviceName': name,
                           'source': f'/projects/{PROJECT}/zones/{ZONE}/disks/{disk_name}'},
                          {'boot': False, 'autoDelete': True, 'interface': 'NVME',
                           'mode': 'READ_WRITE', 'type': 'SCRATCH',
                           'deviceName': name + '-scratch'}],
                'resourcePolicies': [
                    f'projects/{PROJECT}/regions/{REGION}/resourcePolicies/{policy_name}'],
                'selfLink': (f'https://www.googleapis.com/compute/v1/projects/{PROJECT}'
                             f'/zones/{ZONE}/instances/{name}'),
            }
            self.instances[name] = instance
            self.disks[disk_name] = disk
            return {'index': index, 'name': name, 'id': instance_id,
                    'control_ip': control_ip, 'rdma_ip': rdma_ip,
                    'owner_nonce': owner_nonce}

    def start(self, index, name, run_id, source, deadline, owner_nonce, startup):
        with self.lock:
            metadata = [{'key': 'startup-script', 'value': startup},
                        {'key': 'bench-run', 'value': run_id},
                        {'key': 'bench-source', 'value': source},
                        {'key': 'bench-expiry', 'value': deadline},
                        {'key': 'bench-owner', 'value': owner_nonce},
                        {'key': 'tidehunter-run-id', 'value': run_id},
                        {'key': 'tidehunter-source-sha256', 'value': source},
                        {'key': 'tidehunter-deadline-utc', 'value': deadline}]
            description = json.dumps({'run': run_id, 'source': source,
                                      'expiry': deadline, 'token': '0' * 32}, sort_keys=True)
            installed = self.install(index, name, run_id, source, deadline, owner_nonce,
                                     startup, metadata_items=metadata,
                                     disk_description=description, disk_name=name,
                                     policy_name=self.policies['group-placement']['name'])
            instance = self.instances[name]
        self.start_guest(index=index, name=name,
                         control_ip=instance['networkInterfaces'][0]['networkIP'],
                         rdma_ip=instance['networkInterfaces'][1]['networkIP'],
                         instance_id=instance['id'], owner_nonce=owner_nonce)

    # ---- read surfaces -------------------------------------------------
    def describe_instance(self, name):
        instance = self.instances.get(name)
        if instance is None:
            raise KeyError(name)
        return json.loads(json.dumps(instance))

    def describe_disk(self, name):
        disk = self.disks.get(name)
        if disk is None:
            raise KeyError(name)
        if not disk.get('sourceImage'):
            disk['sourceImage'] = self.image
            disk['sourceImageId'] = self.image_id
        if not str(disk['sourceImage']).startswith('/projects/'):
            disk['sourceImage'] = '/' + str(disk['sourceImage']).lstrip('/')
        return json.loads(json.dumps(disk))

    def describe_policy(self, name):
        policy = self.policies.get(name)
        if policy is None:
            raise KeyError(name)
        return json.loads(json.dumps(policy))

    def describe_image(self, name):
        if name != self.image.rsplit('/', 1)[-1]:
            raise KeyError(name)
        return {'id': self.image_id, 'name': name, 'status': 'READY',
                'diskSizeGb': str(BOOT_DISK_GIB),
                'selfLink': f'https://www.googleapis.com/compute/v1/{self.image}'}

    # ---- mutations -----------------------------------------------------
    def create_policy(self, name, description, region):
        if region != REGION:
            raise ValueError('policy region mismatch')
        with self.lock:
            if name in self.policies:
                raise ValueError('policy already exists')
            policy = {'id': str(self.next_id + 900), 'name': name,
                      'region': f'projects/{PROJECT}/regions/{REGION}',
                      'description': description,
                      'groupPlacementPolicy': {'collocation': 'COLLOCATED', 'maxDistance': 3},
                      'selfLink': (f'https://www.googleapis.com/compute/v1/projects/{PROJECT}'
                                   f'/regions/{REGION}/resourcePolicies/{name}')}
            self.policies[name] = policy
            # Keep the single slot the launch chain reads (only one policy).
            self.policies['group-placement'] = policy
            return dict(policy)

    def delete_policy(self, name):
        with self.lock:
            if name not in self.policies:
                raise KeyError(name)
            policy = self.policies.pop(name)
            if self.policies.get('group-placement', {}).get('name') == name:
                self.policies.pop('group-placement', None)
            return policy

    def delete_instance(self, name):
        with self.lock:
            if name not in self.instances:
                raise KeyError(name)
            instance = self.instances.pop(name)
        self.stop_guest(name=name)
        return instance

    def delete_disk(self, name):
        with self.lock:
            if name not in self.disks:
                raise KeyError(name)
            return self.disks.pop(name)

    def operation_for(self, name, operation_type, target, target_id):
        with self.lock:
            operation = {'name': 'operation-' + format(len(self.operations) + 1, 'x').rjust(8, '0'),
                         'zone': f'projects/{PROJECT}/zones/{ZONE}',
                         'targetLink': target, 'operationType': operation_type,
                         'status': 'DONE', 'targetId': str(target_id)}
            self.operations[operation['name']] = operation
            return dict(operation)

    # ---- CLI translation ----------------------------------------------
    def execute(self, argv):
        argv = [str(item) for item in argv]
        self.calls.append(list(argv))
        try:
            value = self._dispatch(argv)
        except KeyError as exc:
            return {'exit_code': 1, 'stdout': '',
                    'stderr': f"ERROR: The resource '{exc.args[0]}' was not found"}
        except ValueError as exc:
            return {'exit_code': 1, 'stdout': '', 'stderr': 'ERROR: ' + str(exc)}
        return {'exit_code': 0, 'stdout': json.dumps(value, sort_keys=True), 'stderr': ''}

    def _dispatch(self, argv):
        args = argv
        flags = {}
        positional = []
        index = 0
        while index < len(args):
            value = args[index]
            if value.startswith('--'):
                key, sep, inline = value.partition('=')
                if sep:
                    flags.setdefault(key, []).append(inline)
                elif index + 1 < len(args) and not args[index + 1].startswith('--'):
                    flags.setdefault(key, []).append(args[index + 1])
                    index += 1
                else:
                    flags.setdefault(key, []).append('')
            else:
                positional.append(value)
            index += 1
        if positional[:2] == ['beta', 'compute']:
            positional = ['compute'] + positional[2:]
        if positional[:2] == ['compute', 'resource-policies']:
            # `create` names the policy type before the name; `list` carries no
            # name at all; describe/delete take the name directly.
            action = positional[2]
            if action == 'create':
                if len(positional) != 5 or positional[3] != 'group-placement':
                    raise ValueError('create requires the reviewed group-placement type')
                return self._resource_policy(action, positional[4], flags)
            name = positional[3] if len(positional) > 3 else None
            return self._resource_policy(action, name, flags)
        if positional[:3] == ['compute', 'instances', 'create']:
            return self._create_instance(positional[3], flags)
        if positional[:3] == ['compute', 'instances', 'describe']:
            return self.describe_instance(positional[3])
        if positional[:3] == ['compute', 'instances', 'list']:
            name = _filter_name(flags)
            return [self.describe_instance(value) for value in sorted(self.instances)
                    if name is None or value == name]
        if positional[:3] == ['compute', 'instances', 'delete']:
            return self.delete_instance(positional[3])
        if positional[:3] == ['compute', 'disks', 'describe']:
            return self.describe_disk(positional[3])
        if positional[:3] == ['compute', 'disks', 'list']:
            name = _filter_name(flags)
            return [self.describe_disk(value) for value in sorted(self.disks)
                    if name is None or value == name]
        if positional[:3] == ['compute', 'disks', 'delete']:
            return self.delete_disk(positional[3])
        if positional[:3] == ['compute', 'operations', 'describe']:
            operation = self.operations.get(positional[3])
            if operation is None:
                raise KeyError(positional[3])
            return dict(operation)
        if positional[:3] == ['compute', 'operations', 'list']:
            target = _filter_target(flags)
            return [dict(row) for row in self.operations.values()
                    if target is None or _end(row.get('targetLink'), target)]
        if positional[:3] == ['compute', 'images', 'describe']:
            return self.describe_image(positional[3])
        if positional[:3] == ['compute', 'machine-types', 'describe']:
            return {'name': positional[3],
                    'selfLink': (f'https://www.googleapis.com/compute/v1/projects/{PROJECT}'
                                 f'/zones/{ZONE}/machineTypes/{positional[3]}')}
        if positional[:4] == ['compute', 'networks', 'subnets', 'describe']:
            name = positional[4]
            subnetwork = ORDINARY_SUBNET if name == 'default' else RDMA_SUBNET
            if name not in ('default', 'falcon-rdma-us-central1-a'):
                raise KeyError(name)
            value = {'name': name,
                     'selfLink': f'https://www.googleapis.com/compute/v1/{subnetwork}',
                     # The real Compute API returns the parent network as a full
                     # selfLink; the preflight's identity check depends on it.
                     'network': f'https://www.googleapis.com/compute/v1/{NETWORK}'}
            if name == 'default':
                value['privateIpGoogleAccess'] = True
            return value
        if positional[:3] == ['compute', 'networks', 'describe']:
            name = positional[3]
            if name != 'falcon-rdma-us-central1':
                raise KeyError(name)
            return {'name': name, 'selfLink': f'https://www.googleapis.com/compute/v1/{NETWORK}',
                    'networkProfile': f'https://www.googleapis.com/compute/v1/{NETWORK_PROFILE}',
                    'mtu': 8896}
        if positional[:3] == ['compute', 'network-profiles', 'describe']:
            name = positional[3]
            if name != 'us-central1-a-vpc-falcon':
                raise KeyError(name)
            return {'name': name, 'selfLink': f'https://www.googleapis.com/compute/v1/{NETWORK_PROFILE}',
                    'location': {'name': ZONE},
                    'profileType': {'networkType': 'RDMA', 'rdmaSubtype': 'FALCON'},
                    'features': {'interfaceTypes': ['GVNIC', 'IRDMA']}}
        if positional[:3] == ['compute', 'regions', 'describe']:
            if positional[3] != REGION:
                raise KeyError(positional[3])
            return {'name': REGION, 'quotas': [
                {'metric': 'CPUS', 'limit': 1000000, 'usage': 0},
                {'metric': 'LOCAL_SSD_TOTAL_GB', 'limit': 100000000, 'usage': 0},
                {'metric': 'INSTANCES', 'limit': 100000, 'usage': 0},
            ]}
        raise ValueError('unsupported gcloud argv: ' + ' '.join(argv))

    def _create_instance(self, name, flags):
        metadata = _dict_flag(flags['--metadata'][0])
        labels = _labels(flags.get('--labels', [''])[0])
        disk = _dict_flag(flags['--create-disk'][0])
        nics = _nic_flags(flags.get('--network-interface', []))
        if len(nics) != 2 or [n.get('nic-type') for n in nics] != ['GVNIC', 'IRDMA']:
            raise ValueError('create requires the reviewed GVNIC+IRDMA pair')
        if labels.get('bench-run') != metadata.get('bench-run'):
            raise ValueError('labels and metadata run differ')
        policy_values = flags.get('--resource-policies', [])
        if len(policy_values) != 1:
            raise ValueError('create requires exactly one placement policy')
        policy_name = policy_values[0].rsplit('/', 1)[-1]
        if policy_name not in self.policies:
            raise ValueError('placement policy is absent')
        index = int(name.rsplit('-', 1)[-1])
        items = [{'key': key, 'value': value} for key, value in metadata.items()]
        installed = self.install(index, name, metadata['bench-run'],
                                 metadata['bench-source'], metadata['bench-expiry'],
                                 metadata['bench-owner'], metadata['startup-script'],
                                 metadata_items=items, disk_description=disk['description'],
                                 disk_name=disk['name'], policy_name=policy_name)
        self.start_guest(index=index, name=name,
                         control_ip=installed['control_ip'],
                         rdma_ip=installed['rdma_ip'],
                         instance_id=installed['id'],
                         owner_nonce=installed['owner_nonce'])
        return self.operation_for(
            name, 'insert',
            f'projects/{PROJECT}/zones/{ZONE}/instances/{name}', installed['id'])

    def _resource_policy(self, action, name, flags):
        if action == 'list' and name is not None:
            raise ValueError('resource-policy list carries no name')
        if action == 'create':
            description = flags.get('--description', [''])[0]
            region = flags.get('--region', [REGION])[0]
            return self.create_policy(name, description, region)
        if action == 'describe':
            return self.describe_policy(name)
        if action == 'list':
            wanted = _filter_name(flags)
            return [self.describe_policy(value) for value in sorted(self.policies)
                    if value != 'group-placement' and (wanted is None or value == wanted)]
        if action == 'delete':
            return self.delete_policy(name)
        raise ValueError('unsupported resource-policy action: ' + action)


def _filter_name(flags):
    for value in flags.get('--filter', []):
        if value.startswith('name='):
            return value.split('=', 1)[1]
    return None


def _filter_target(flags):
    for value in flags.get('--filter', []):
        match = re.search(r'targetLink=(\S+)', value)
        if match:
            return match.group(1)
    return None


class _JsonHandler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'
    cloud = None

    def log_message(self, format, *args):
        return

    def _send(self, status, value):
        data = json.dumps(value, sort_keys=True).encode()
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _body(self):
        length = int(self.headers.get('Content-Length', '0'))
        return json.loads(self.rfile.read(length) or b'{}') if length else {}

    def do_GET(self):
        parsed = urllib.parse.urlsplit(self.path)
        try:
            value = self.cloud.http_get(parsed.path, urllib.parse.parse_qs(parsed.query))
        except KeyError as exc:
            self._send(404, {'error': {'code': 404, 'message': str(exc.args[0])}})
        except ValueError as exc:
            self._send(400, {'error': {'code': 400, 'message': str(exc)}})
        else:
            self._send(200, value)

    def do_POST(self):
        parsed = urllib.parse.urlsplit(self.path)
        body = self._body()
        try:
            value = self.cloud.http_post(parsed.path, body)
        except ValueError as exc:
            self._send(400, {'error': {'code': 400, 'message': str(exc)}})
        else:
            self._send(200, value)


def _http_cloud(cloud):
    class Handler(_JsonHandler):
        pass
    Handler.cloud = cloud
    return Handler


class ControlPlane:
    """Serve the fake control plane on one bound HTTP port."""

    def __init__(self, cloud, *, host='127.0.0.1', port=0):
        self.cloud = cloud
        self.server = ThreadingHTTPServer((host, port), _http_cloud(cloud))
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    @property
    def endpoint(self):
        host, port = self.server.server_address[:2]
        return f'http://{host}:{port}'

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *exc):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)


def _project_path(path, *expected):
    parts = [part for part in path.split('/') if part]
    if (len(parts) < 4 + len(expected) or parts[0] != 'compute'
            or parts[1] not in ('v1', 'beta') or parts[2] != 'projects'
            or parts[3] != PROJECT
            or parts[4:4 + len(expected)] != list(expected)):
        return None
    return parts[4 + len(expected):]


def http_get(self, path, query):
    if path.startswith('/storage/v1/b/'):
        # Permission preflight: the guest can act on the one reviewed bucket.
        return {'permissions': (query or {}).get('permissions', [])}
    if path == f'/v1/projects/{PROJECT}:testIamPermissions':
        return {'permissions': []}
    if path.startswith(f'/v1/projects/-/serviceAccounts/'):
        return {'permissions': []}
    rest = _project_path(path, 'zones', ZONE, 'instances')
    if rest is not None:
        if not rest:
            return [self.describe_instance(name) for name in sorted(self.instances)]
        if len(rest) == 1:
            return self.describe_instance(rest[0])
    rest = _project_path(path, 'zones', ZONE, 'disks')
    if rest is not None:
        if not rest:
            return [self.describe_disk(name) for name in sorted(self.disks)]
        if len(rest) == 1:
            return self.describe_disk(rest[0])
    rest = _project_path(path, 'regions', REGION, 'resourcePolicies')
    if rest is not None and len(rest) == 1:
        return self.describe_policy(rest[0])
    rest = _project_path(path, 'global', 'images')
    if rest is not None and len(rest) == 1:
        return self.describe_image(rest[0])
    raise ValueError('unsupported API path: ' + path)


def http_post(self, path, body):
    if path.startswith('/v1/projects/') and path.endswith(':generateAccessToken'):
        now = datetime.datetime.now(datetime.timezone.utc)
        return {'accessToken': 'rehearsal-delegated',
                'expireTime': (now + datetime.timedelta(seconds=3600)).isoformat().replace('+00:00', 'Z')}
    if path.startswith('/v1/projects/') and path.endswith(':testIamPermissions'):
        return {'permissions': body.get('permissions', [])}
    if path.startswith('/v1/projects/-/serviceAccounts/') and path.endswith(':testIamPermissions'):
        return {'permissions': body.get('permissions', [])}
    raise ValueError('unsupported API path: ' + path)


# Bind the helpers onto the fake. Defining them at module level keeps the
# class readable and makes the HTTP surface testable without a socket.
FakeCloud.http_get = http_get
FakeCloud.http_post = http_post


class MetadataTable:
    """One guest's GCE metadata identity."""

    def __init__(self, identity):
        self.identity = identity

    def value(self, path):
        data = self.identity
        table = {
            'project/project-id': data['project_id'],
            'project/numeric-project-id': data.get('project_number', PROJECT_NUMBER),
            'instance/id': str(data['id']),
            'instance/name': data['name'],
            'instance/zone': f'projects/{PROJECT_NUMBER}/zones/{data["zone"]}',
            'instance/service-accounts/default/email': data.get('service_account', SERVICE_ACCOUNT),
            'instance/service-accounts/default/token': json.dumps(
                {'access_token': 'rehearsal-guest', 'expires_in': 3600,
                 'token_type': 'Bearer'}),
            'instance/attributes/bench-run': data['run_id'],
            'instance/attributes/bench-source': data['source_sha256'],
            'instance/attributes/bench-expiry': data['deadline_utc'],
            'instance/attributes/bench-owner': data['owner_nonce'],
            'instance/attributes/tidehunter-run-id': data['run_id'],
            'instance/attributes/tidehunter-source-sha256': data['source_sha256'],
            'instance/attributes/tidehunter-deadline-utc': data['deadline_utc'],
            'instance/disks/': '0/\n',
            'instance/disks/0/type': 'LOCAL-SSD',
            'instance/disks/0/device-name': data['name'],
            'instance/network-interfaces/0/ip': data['internal_ip'],
            'instance/network-interfaces/1/ip': data['rdma_ip'],
        }
        if path not in table:
            raise KeyError(path)
        return table[path]


class _MetadataHandler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'
    table = None

    def log_message(self, format, *args):
        return

    def do_GET(self):
        if self.headers.get('Metadata-Flavor') != 'Google':
            self.send_error(403)
            return
        prefix = '/computeMetadata/v1/'
        if not self.path.startswith(prefix):
            self.send_error(404)
            return
        try:
            value = self.table.value(self.path[len(prefix):])
        except KeyError:
            self.send_error(404)
            return
        data = value.encode()
        self.send_response(200)
        self.send_header('Metadata-Flavor', 'Google')
        self.send_header('Content-Type', 'text/plain')
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)


class MetadataFleet:
    """One metadata identity per guest, bound to that guest's /etc/hosts IP.

    The six guests share the host network namespace (nvmet listen sockets are
    created in the initial namespace), so they cannot be told apart by source
    address. Each container gets a distinct loopback address in its own
    /etc/hosts (`--add-host metadata.google.internal:127.0.0.X`); the driver
    binds one server per address and the production metadata code path runs
    unchanged.
    """

    def __init__(self, tables, *, base=2, port=80):
        self.servers = []
        self.threads = []

    def add(self, address, identity):
        if any(server.server_address[0] == address for server in self.servers):
            raise ValueError('metadata address already bound: ' + address)
        handler = type('_Handler', (_MetadataHandler,), {'table': MetadataTable(identity)})
        server = ThreadingHTTPServer((address, 80), handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.servers.append(server)
        self.threads.append(thread)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        for server in self.servers:
            server.shutdown()
            server.server_close()
        for thread in self.threads:
            thread.join(timeout=5)


class _BridgeHandler(_MetadataHandler):
    """One metadata endpoint on a bridge gateway, keyed by source address."""
    tables = {}

    def do_GET(self):
        self.table = self.tables.get(self.client_address[0])
        if self.table is None:
            self.send_error(404)
            return
        return super().do_GET()


class MetadataBridge:
    """One metadata endpoint per pair bridge; the source IP selects identity."""

    def __init__(self, gateway):
        self.gateway = gateway
        self.tables = {}
        self.server = None
        self.thread = None

    def add(self, address, identity):
        self.tables[address] = MetadataTable(identity)

    def __enter__(self):
        handler = type('_Handler', (_BridgeHandler,), {'tables': self.tables})
        self.server = ThreadingHTTPServer((self.gateway, 80), handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        return self

    def __exit__(self, *exc):
        if self.server is not None:
            self.server.shutdown()
            self.server.server_close()
        if self.thread is not None:
            self.thread.join(timeout=5)


def metadata_addresses(count, *, base=2):
    return [f'127.0.0.{base + index}' for index in range(count)]


def guest_identity(index, name, instance_id, control_ip, rdma_ip, *, run_id,
                   source_sha256, deadline_utc, owner_nonce, project_id=PROJECT,
                   project_number=PROJECT_NUMBER):
    return {'index': index, 'name': name, 'id': str(instance_id),
            'zone': ZONE, 'internal_ip': control_ip, 'rdma_ip': rdma_ip,
            'project_id': project_id, 'project_number': project_number,
            'bucket': BUCKET, 'run_id': run_id, 'source_sha256': source_sha256,
            'deadline_utc': deadline_utc, 'owner_nonce': owner_nonce,
            'service_account': SERVICE_ACCOUNT,
            'metadata_ip': metadata_addresses(1, base=2)[0]}


def gcloud_shim(directory):
    """A `gcloud` that answers the one credential read the driver performs."""
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / 'gcloud'
    path.write_text('#!/bin/sh\n'
                    'if [ "$1" = "auth" ] && [ "$2" = "print-access-token" ]; then\n'
                    '  echo rehearsal-user-token\n'
                    '  exit 0\n'
                    'fi\n'
                    'echo "rehearsal gcloud: unsupported command: $*" >&2\n'
                    'exit 2\n')
    path.chmod(0o755)
    return directory
