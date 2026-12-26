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
# Restart, settle, connect, value preparation and the short read-back.
SWEEP_SESSION_SECONDS = 600


def sweep_cells(name, value_size=4096):
    """Point reads only: they come before any write, as in the matrix. The
    read-back is of the same bytes at every value size."""
    cell = store_trial._cell
    cells = [cell("read", 16, SWEEP_SECONDS), cell("read", 64, SWEEP_SECONDS),
             cell("read", 16, SWEEP_SECONDS, batch=16)]
    keys = SWEEP_READ_BACK_KEYS * 4096 // value_size
    return [{**found, "name": f"{found['name']}-{name}", "read_back_keys": keys}
            for found in cells]


# The size fleets take the sweep's best, 12 gRPC threads; it was the largest
# value tried, so the first of them also tries 16.
SIZE_VARIANTS = (("grpc12", {"server.grpc-concurrency": 12}),
                 ("grpc16", {"server.grpc-concurrency": 16}))


def sweep(job, variants=VARIANTS):
    """The job with two clients, one reread per variant before its own cells,
    which then run with the best one."""
    swept = [{"archive_io_queues": None, "queues": name, "variant": name,
              "server_settings": settings, "cells": sweep_cells(name, job["value_size"])}
             for name, settings in variants]
    own = job["rereads"][-1]
    job = {**job, "clients": 2,
           "rereads": swept + [{**own, "server_settings": "best-variant"}]}
    cells = sum(cell["seconds"] + 30 for cell in swept[0]["cells"])
    job["case_limit_seconds"] += len(swept) * (cells + SWEEP_SESSION_SECONDS)
    return job
