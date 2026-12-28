"""Machine type of each fleet slot, and the application machines.

A fleet is slot 0, the application machine that drives the run, then its storage
hosts, then any further application machines. `spec['machine_type']` is the
application machines' type; `storage_machine_type` differs when the storage hosts
are bigger or smaller; `application_hosts` is 2 when the run needs a second
client machine. `owner_hosts` counts every host but slot 0.
"""
from gcp_runtime import LOCAL_SSD_COUNTS

DEFAULT_MACHINE = 'z4m-highmem-16'
# At most this many machines may be active over all runs at once.
MAX_ACTIVE_MACHINES = 12
# The Z4M family's local SSD quota in us-central1 (168,000 GB of 14,000 GB
# each), which the regional quota API does not list.
MAX_ACTIVE_LOCAL_SSDS = 12


def application_hosts(spec):
    count = spec.get('application_hosts', 1)
    if type(count) is not int or count not in (1, 2):
        raise ValueError('application_hosts must be 1 or 2')
    return count


def mixed(spec, application_type=None):
    application = application_type or spec.get('machine_type', DEFAULT_MACHINE)
    return spec.get('storage_machine_type', application) != application


def machine_types(spec, application_type=None):
    """The machine type of every fleet slot, in slot order."""
    application = application_type or spec.get('machine_type', DEFAULT_MACHINE)
    storage_type = spec.get('storage_machine_type', application)
    hosts = spec.get('owner_hosts', 5) + 1
    extra = application_hosts(spec) - 1
    storage = hosts - 1 - extra
    # The single-node engine's fleet has no storage role: its second machine
    # only proves the fabric and may be a smaller one.
    single = spec.get('owner_hosts') == 1 and 'native' in spec.get('backends', ())
    if (extra or storage_type != application) and storage < 2 and (extra or not single):
        raise ValueError('a role-typed or two-client fleet needs two storage hosts or more')
    for machine in (application, storage_type):
        if machine not in LOCAL_SSD_COUNTS:
            raise ValueError('machine type must have an admitted local SSD layout: ' + str(machine))
    return [application] + [storage_type] * storage + [application] * extra


def cpus(machine):
    return int(machine.rsplit('-', 1)[-1])


def shape(types):
    """The regional quota one fleet of these machines takes."""
    ssds = sum(LOCAL_SSD_COUNTS[machine] for machine in types)
    return {'instances': len(types), 'vcpus': sum(cpus(machine) for machine in types),
            'local_ssds': ssds, 'local_ssd_gib': ssds * 14000}


def creation_types(types, candidates):
    """Types in VM creation order: the fleet, then application spares that
    placement picks from."""
    return types + [types[0]] * (candidates - len(types))


def choose_roles(servers, types, application_type, storage_type, applications_wanted,
                 owners_per_server):
    """The slot-ordered VM names of a role-typed fleet, or None.

    `servers` maps each candidate to its physical server and `types` to its
    machine type, both in creation order. No storage host shares an application
    machine's server, application machines do not share one, and storage hosts
    share one server only up to `owners_per_server`.
    """
    storage = [name for name in servers if types[name] == storage_type]
    used = {}
    for name in storage:
        if servers[name] is None:
            return None
        used[servers[name]] = used.get(servers[name], 0) + 1
    if any(count > owners_per_server for count in used.values()):
        return None
    free, taken = [], set(used)
    for name, server in servers.items():
        if types[name] == application_type and server is not None and server not in taken:
            free.append(name)
            taken.add(server)
    if len(free) < applications_wanted:
        return None
    return [free[0], *storage, *free[1:applications_wanted]]
