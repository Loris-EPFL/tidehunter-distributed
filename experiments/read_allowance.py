"""The engine's coordinator read memory charge, in one place.

Mirrors `tidehunter/src/distributed/remote_db.rs` (`validate_read_memory`) and
`tcp/live_read.rs`. Every calling thread reads on
its own private ring; the engine charges the bounded ring pool, one owner-wide
grant table and one owner-wide live-pin set, the value cache and the pending
read byte budget.
"""

MIB = 1024**2
GIB = 1024**3

READ_GRANTS_PER_OWNER = 32
LIVE_READ_PIN_CAPACITY = 16 * 1024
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


def coordinator_read_allowance_bytes(*, owners, cache_bytes=0,
                                     max_pending_reads=DEFAULT_MAX_PENDING_READS,
                                     read_grants_per_owner=READ_GRANTS_PER_OWNER,
                                     pending_read_bytes=READ_PENDING_BYTES,
                                     coordinator_memory_mib=None):
    """The allowance that covers the engine's direct-read memory charge.

    The charge is `max_pending_reads * DIRECT_READ_RING_BYTES`, plus one owner
    grant table and one owner live-pin set per owner, plus the value cache and
    the pending read budget.
    """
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
