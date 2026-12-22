"""The engine's coordinator read memory charge, in one place.

Mirrors `tidehunter/src/distributed/remote_db.rs` (`validate_read_memory`) and
`tcp/live_read.rs` (`LIVE_READ_CACHE_CAPACITY`). Every calling thread reads on
its own private ring; the engine charges the bounded ring pool, one owner-wide
grant table and one owner-wide live-pin set, the value cache and the pending
read byte budget.
"""

MIB = 1024**2
GIB = 1024**3

# Legacy planner constants retained for campaign scripts that still describe
# reviewed cells. They do not configure the engine and are not written into a
# prepared database.
LIVE_READ_CACHE_CAPACITY = 8
MAX_AUTO_READ_LANES = 16
DEFAULT_MAX_INLINE_READS_PER_LANE = 8

READ_GRANTS_PER_OWNER = 32
LIVE_READ_PIN_CAPACITY = 1024
NON_LANE_LIVE_PIN_RESERVE = 64
OWNER_LIVE_PIN_CAPACITY = LIVE_READ_PIN_CAPACITY - NON_LANE_LIVE_PIN_RESERVE
READ_GRANT_METADATA_BYTES = 8192 + 256
READ_PIN_METADATA_BYTES = 128
DIRECT_READ_RING_RETAIN_BYTES = 64 * 1024
DIRECT_READ_RING_BYTES = 32 * 1024 + 2 * DIRECT_READ_RING_RETAIN_BYTES
DEFAULT_MAX_PENDING_READS = 256
READ_PENDING_BYTES = 64 * MIB
MIN_COORDINATOR_READ_ALLOWANCE_BYTES = 512 * MIB
MAX_COORDINATOR_READ_ALLOWANCE_BYTES = 16 * GIB
# The read slice never exceeds three quarters of the coordinator host memory,
# the same bound `validate_read_tier_memory` applies to a read-tier job.
COORDINATOR_READ_ALLOWANCE_RAM = (3, 4)


def live_inflight_bytes(requests):
    """Legacy live-controller request byte bound used by old plans."""
    if type(requests) is not int or not 1 <= requests <= 1024:
        raise ValueError("live_max_inflight_requests must be an integer in 1..1024")
    return min(1024**3, requests * 512 * 1024)


def resolved_read_lanes(read_lanes, coordinator_cpus, owners):
    """Legacy per-owner lane count used only to decode old campaign jobs."""
    if type(owners) is not int or owners < 1:
        raise ValueError("read lanes need a positive owner count")
    if read_lanes is not None:
        if type(read_lanes) is not int or not 1 <= read_lanes <= 1024:
            raise ValueError("read_lanes must be an integer in 1..1024")
        return read_lanes
    if type(coordinator_cpus) is not int or coordinator_cpus < 1:
        raise ValueError("automatic read lanes need the coordinator host CPU count")
    return max(1, min(MAX_AUTO_READ_LANES, coordinator_cpus // 2))


def coordinator_read_allowance_bytes(*, owners, cache_bytes=0,
                                     max_pending_reads=DEFAULT_MAX_PENDING_READS,
                                     read_grants_per_owner=READ_GRANTS_PER_OWNER,
                                     pending_read_bytes=READ_PENDING_BYTES,
                                     coordinator_memory_mib=None, **legacy):
    """The allowance that covers the engine's direct-read memory charge.

    The charge is `max_pending_reads * DIRECT_READ_RING_BYTES`, plus one owner
    grant table and one owner live-pin set per owner, plus the value cache and
    the pending read budget. Legacy lane-shaped keyword arguments are ignored.
    """
    legacy_keys = {"read_lanes", "coordinator_cpus", "requests",
                   "poll_queues", "ring_bytes"}
    if legacy_keys.intersection(legacy):
        # Old campaign planners still decode their reviewed lane cells. Keep
        # their arithmetic for those descriptors; new config writers call the
        # direct-ring path below.
        lanes = resolved_read_lanes(
            legacy.get("read_lanes"), legacy.get("coordinator_cpus"), owners)
        rings = 2 if legacy.get("poll_queues") else 1
        ring_bytes = legacy.get("ring_bytes")
        if ring_bytes is None:
            ring = live_inflight_bytes(legacy.get("requests"))
        elif type(ring_bytes) is not int or ring_bytes < 1:
            raise ValueError("ring_bytes must be a positive integer")
        else:
            ring = ring_bytes
        need = lanes * owners * LIVE_READ_CACHE_CAPACITY * rings * ring + cache_bytes + READ_PENDING_BYTES
        allowance = max(MIN_COORDINATOR_READ_ALLOWANCE_BYTES, need)
        if allowance > MAX_COORDINATOR_READ_ALLOWANCE_BYTES:
            raise ValueError(
                f"coordinator read allowance {allowance} exceeds the "
                f"{MAX_COORDINATOR_READ_ALLOWANCE_BYTES} byte campaign cap")
        if coordinator_memory_mib is not None:
            numerator, denominator = COORDINATOR_READ_ALLOWANCE_RAM
            cap = int(coordinator_memory_mib) * MIB * numerator // denominator
            if allowance > cap:
                raise ValueError(
                    f"coordinator read allowance {allowance} exceeds "
                    f"{numerator}/{denominator} of the coordinator host memory ({cap} bytes)")
        return allowance
    if type(owners) is not int or owners < 1:
        raise ValueError("owners must be a positive integer")
    if type(cache_bytes) is not int or cache_bytes < 0:
        raise ValueError("cache_bytes must be a nonnegative integer")
    if type(max_pending_reads) is not int or max_pending_reads < 1:
        raise ValueError("max_pending_reads must be a positive integer")
    if type(read_grants_per_owner) is not int or not 1 <= read_grants_per_owner <= 256:
        raise ValueError("read_grants_per_owner must be an integer in 1..256")
    if type(pending_read_bytes) is not int or pending_read_bytes < 1:
        raise ValueError("pending_read_bytes must be a positive integer")
    owner_metadata = (
        read_grants_per_owner * READ_GRANT_METADATA_BYTES
        + OWNER_LIVE_PIN_CAPACITY * READ_PIN_METADATA_BYTES
    )
    need = (
        max_pending_reads * DIRECT_READ_RING_BYTES
        + owners * owner_metadata
        + cache_bytes
        + pending_read_bytes
    )
    allowance = max(MIN_COORDINATOR_READ_ALLOWANCE_BYTES, need)
    if allowance > MAX_COORDINATOR_READ_ALLOWANCE_BYTES:
        raise ValueError(
            f"coordinator read allowance {allowance} exceeds the "
            f"{MAX_COORDINATOR_READ_ALLOWANCE_BYTES} byte campaign cap")
    if coordinator_memory_mib is not None:
        numerator, denominator = COORDINATOR_READ_ALLOWANCE_RAM
        cap = int(coordinator_memory_mib) * MIB * numerator // denominator
        if allowance > cap:
            raise ValueError(
                f"coordinator read allowance {allowance} exceeds "
                f"{numerator}/{denominator} of the coordinator host memory ({cap} bytes)")
    return allowance
