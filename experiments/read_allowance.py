"""The engine's coordinator read memory charge, in one place.

Mirrors `tidehunter/src/distributed/remote_db.rs` (`validate_lane_memory`,
`read_lane_bytes`, `auto_read_lanes`) and `tcp/live_read.rs`
(`LIVE_READ_CACHE_CAPACITY`). The KV harness plans its campaigns with these
functions and the prepared layouts budget their documents with the same ones,
so a change to the engine charge is a change to this module only.
"""

MIB = 1024**2
GIB = 1024**3

# One lane keeps this many grant rings, each ring retains up to
# `max_inflight_bytes`, and a poll queue adds a second ring per grant. The read
# cache and the pending-read window are charged once, not per lane. A
# coordinator that omits `read_lanes` takes half the host CPUs, at least one and
# at most `MAX_AUTO_READ_LANES`, for every owner. The count is per owner and
# does not divide by the owner count.
LIVE_READ_CACHE_CAPACITY = 8
MAX_AUTO_READ_LANES = 16
# Engine default `max_inline_reads_per_lane`: inline flights one lane admits at
# the same time. One is the exclusive-lane behavior.
DEFAULT_MAX_INLINE_READS_PER_LANE = 8
READ_PENDING_BYTES = 64 * MIB
MIN_COORDINATOR_READ_ALLOWANCE_BYTES = 512 * MIB
MAX_COORDINATOR_READ_ALLOWANCE_BYTES = 16 * GIB
# The read slice never exceeds three quarters of the coordinator host memory,
# the same bound `validate_read_tier_memory` applies to a read-tier job.
COORDINATOR_READ_ALLOWANCE_RAM = (3, 4)


def live_inflight_bytes(requests):
    """The engine's `max_inflight_bytes` for a live request bound."""
    if type(requests) is not int or not 1 <= requests <= 1024:
        raise ValueError("live_max_inflight_requests must be an integer in 1..1024")
    return min(1024**3, requests * 512 * 1024)


def resolved_read_lanes(read_lanes, coordinator_cpus, owners):
    """The engine's per-owner lane count; auto takes half the host CPUs.

    The result is per owner and independent of the owner count: keyed skew can
    send most callers to one owner, so lanes must not shrink as the fleet grows.
    `owners` is validated for its callers but does not scale the count.
    """
    if type(owners) is not int or owners < 1:
        raise ValueError("read lanes need a positive owner count")
    if read_lanes is not None:
        if type(read_lanes) is not int or not 1 <= read_lanes <= 1024:
            raise ValueError("read_lanes must be an integer in 1..1024")
        return read_lanes
    if type(coordinator_cpus) is not int or coordinator_cpus < 1:
        raise ValueError("automatic read lanes need the coordinator host CPU count")
    return max(1, min(MAX_AUTO_READ_LANES, coordinator_cpus // 2))


def coordinator_read_allowance_bytes(*, owners, read_lanes, coordinator_cpus,
                                     requests, poll_queues, cache_bytes,
                                     coordinator_memory_mib=None, ring_bytes=None):
    """The allowance that covers the engine's worst-case lane charge.

    The charge is `lanes x owners x LIVE_READ_CACHE_CAPACITY grants x one or two
    rings x max_inflight_bytes`, plus the cache and the pending window.
    `ring_bytes` names the document's own `max_inflight_bytes` when the caller
    prepares one; without it the charge uses the `requests` bound. The result is
    at least the reviewed minimum and never above the coordinator host memory
    cap, which a plan must refuse rather than prepare.
    """
    lanes = resolved_read_lanes(read_lanes, coordinator_cpus, owners)
    rings = 2 if poll_queues else 1
    if ring_bytes is None:
        ring = live_inflight_bytes(requests)
    elif type(ring_bytes) is not int or ring_bytes < 1:
        raise ValueError("ring_bytes must be a positive integer")
    else:
        ring = ring_bytes
    need = (lanes * owners * LIVE_READ_CACHE_CAPACITY * rings * ring
            + cache_bytes + READ_PENDING_BYTES)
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
