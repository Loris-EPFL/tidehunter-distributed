"""TiKV at 4 KiB with two client machines: a short sweep of the server's
thread pools, then the full matrix with the best of them.

Sources (TiKV 8.5): "Tune TiKV Thread Pool Performance" and "TiKV
Configuration File", https://docs.pingcap.com/tidb/v8.5/. The unified read
pool defaults to 80% of the CPUs (12 of 16); the guide suggests 10 while its
use stays below 800%. The gRPC pool defaults to `grpc-raft-conn-num * 3 + 2`
(8 with 16 CPUs since 8.5.4; 5 before) and the guide sees no need to change it
below 80% use. The scheduler pool serves writes only and keeps its default.
"""
import store_trial

# Name and the settings that replace the store's defaults.
VARIANTS = (
    ("default", {}),
    ("readpool10", {"readpool.unified.max-thread-count": 10}),
    ("readpool16", {"readpool.unified.max-thread-count": 16}),
    ("grpc5", {"server.grpc-concurrency": 5}),
    ("grpc12", {"server.grpc-concurrency": 12}),
)
SWEEP_SECONDS = 30
# Each restart is followed by a new client session: the whole read-back would
# take longer than its cells. The matrix session reads every key again.
SWEEP_READ_BACK_KEYS = 2_000_000


def sweep_cells(name):
    """Point reads only: they come before any write, as in the matrix."""
    cell = store_trial._cell
    cells = [cell("read", 16, SWEEP_SECONDS), cell("read", 64, SWEEP_SECONDS),
             cell("read", 16, SWEEP_SECONDS, batch=16)]
    return [{**found, "name": f"{found['name']}-{name}", "read_back_keys": SWEEP_READ_BACK_KEYS}
            for found in cells]


def sweep(job):
    """The job with two clients, one reread per variant before its own cells,
    which then run with the best one."""
    swept = [{"archive_io_queues": None, "queues": name, "variant": name,
              "server_settings": settings, "cells": sweep_cells(name)}
             for name, settings in VARIANTS]
    own = job["rereads"][-1]
    job = {**job, "clients": 2,
           "rereads": swept + [{**own, "server_settings": "best-variant"}]}
    floor = job["fill_floor_keys_per_second"]
    job["case_limit_seconds"] += len(swept) * store_trial.case_seconds(
        job["keys"], floor, swept[0]["cells"])
    return job
