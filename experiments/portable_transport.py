"""Pure orchestration boundary for canonical engine transport configuration.

Control runs over TCP with mutual TLS (`tcp`) or without it (`tcp-trusted`).
Research case names are labels, never serialized runtime backend/transport aliases.
"""
import copy

CASE_TRANSPORTS = {'tidehunter_tcp': 'tcp', 'tidehunter_tcp_trusted': 'tcp-trusted'}
# These are existing driver/research selections, not Rust config aliases.
DRIVER_CASES = {'tcp': 'tidehunter_tcp'}


def select_backends(raw, configured, supported):
    if (not isinstance(configured, list) or not configured
            or any(not isinstance(item, str) or not item for item in configured)
            or len(configured) != len(set(configured))):
        raise ValueError('tracked backend selection must be a nonempty unique list')
    if (not isinstance(supported, (list, tuple, set, frozenset))
            or any(not isinstance(item, str) or not item for item in supported)):
        raise ValueError('supported backend identifiers must be a string collection')
    supported = set(supported)
    if set(configured) - supported:
        raise ValueError('tracked backend selection contains unsupported identifiers')
    if raw is None:
        selected = list(configured)
    else:
        if not isinstance(raw, str):
            raise ValueError('backend selection must be comma-separated text')
        selected = [item.strip() for item in raw.split(',')]
        if not selected or any(not item for item in selected):
            raise ValueError('explicit backend selection must not be empty')
        if len(selected) != len(set(selected)):
            raise ValueError('backend selection contains duplicates')
        if set(selected) - set(supported):
            raise ValueError('backend selection contains unsupported identifiers')
        if set(selected) - set(configured):
            raise ValueError('backend selection is not admitted by tracked config')
    return selected


def validate_transport(value):
    if not isinstance(value, dict):
        raise ValueError('transport must be a canonical object')
    if value.get('kind') not in ('tcp', 'tcp-trusted') or set(value) != {'kind'}:
        raise ValueError('transport must be exactly {"kind": "tcp"} or {"kind": "tcp-trusted"}')
    return {'kind': value['kind']}


def transport_for_case(label):
    if isinstance(label, dict):
        return validate_transport(label)
    try:
        return {'kind': CASE_TRANSPORTS[DRIVER_CASES.get(label, label)]}
    except (KeyError, TypeError):
        raise ValueError('unknown transport research case') from None


def runtime_backend(case_label):
    return 'tidehunter' if case_label in CASE_TRANSPORTS else case_label


def is_trusted(value):
    return validate_transport(value)['kind'] == 'tcp-trusted'


def select_transports(client, owner_transports, count):
    """One transport per owner; the engine admits only the coordinator's own."""
    client = validate_transport(client)
    if type(count) is not int or count < 1:
        raise ValueError('positive owner count required')
    if owner_transports is None:
        return [copy.deepcopy(client) for _ in range(count)]
    if not isinstance(owner_transports, list) or len(owner_transports) != count:
        raise ValueError('owner_transports must cover every owner exactly once')
    owners = [validate_transport(value) for value in owner_transports]
    if any(value != client for value in owners):
        raise ValueError('owner transports must match the coordinator transport')
    return owners
