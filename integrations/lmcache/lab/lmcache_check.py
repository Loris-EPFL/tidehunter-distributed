"""Data check through LMCache's own L2 adapter, with random data.

usage: lmcache_check.py store|reload '<adapter json>'

``store`` stores keys of every size, looks them up, loads and compares them,
deletes some and tries a load into a buffer of the wrong size. ``reload`` is a
new process on the same store, as after an LMCache restart: the kept keys must
load byte for byte, the deleted ones must be gone.
"""

import argparse
import logging
import sys
import tempfile

import torch
from lmcache.cli.commands.bench.l2_adapter_bench.data import (
    create_l1_memory_desc,
    make_memory_objects,
    make_object_keys,
    wait_eventfd,
)
from lmcache.v1.distributed.api import MemoryLayoutDesc
from lmcache.v1.distributed.l2_adapters import create_l2_adapter
from lmcache.v1.distributed.l2_adapters.config import parse_args_to_l2_adapters_config

SIZES = [64 << 10, 1 << 20, 8 << 20, 32 << 20, 80 << 20]
PER_SIZE = 3
TOTAL = sum(SIZES) * PER_SIZE
LAYOUT = {0: MemoryLayoutDesc(shapes=[], dtypes=[])}
failures = []


def expect(ok, what):
    print(("ok   " if ok else "FAIL ") + what)
    if not ok:
        failures.append(what)


def objects(buffer, base):
    """One memory object per key, in the order of the keys."""
    result, offset = [], base
    for size in SIZES:
        result += make_memory_objects(buffer, PER_SIZE, size, offset)
        offset += PER_SIZE * size
    return result


def content(index, size):
    generator = torch.Generator().manual_seed(1000 + index)
    return torch.randint(0, 256, (size,), dtype=torch.uint8, generator=generator)


def wait_for(adapter_fd, query, task):
    while (result := query(task)) is None:
        assert wait_eventfd(adapter_fd, timeout=120), "no completion within 120 s"
    return result


def store(adapter, keys, objs):
    task = adapter.submit_store_task(keys, objs)
    done = {}
    while task not in done:
        assert wait_eventfd(adapter.get_store_event_fd(), timeout=120), "store timeout"
        done.update(adapter.pop_completed_store_tasks())
    return done[task].is_successful()


def lookup(adapter, keys):
    task = adapter.submit_lookup_and_lock_task(keys, LAYOUT)
    bitmap = wait_for(
        adapter.get_lookup_and_lock_event_fd(),
        adapter.query_lookup_and_lock_result,
        task,
    )
    found = [bitmap.test(i) for i in range(len(keys))]
    adapter.submit_unlock([key for key, hit in zip(keys, found) if hit])
    return found


def load(adapter, keys, objs):
    for obj in objs:
        obj.raw_data.fill_(0xEE)
    task = adapter.submit_load_task(keys, objs)
    bitmap = wait_for(adapter.get_load_event_fd(), adapter.query_load_result, task)
    return [bitmap.test(i) for i in range(len(keys))]


def check_load(adapter, keys, objs, present, label):
    found = lookup(adapter, keys)
    expect(found == present, f"{label}: lookup found {sum(found)} of {sum(present)}")
    loaded = load(adapter, keys, objs)
    expect(loaded == present, f"{label}: loaded {sum(loaded)} of {sum(present)}")
    wrong = [
        index
        for index, obj in enumerate(objs)
        if present[index]
        and not torch.equal(obj.raw_data, content(index, obj.raw_data.numel()))
    ]
    expect(not wrong, f"{label}: bytes of {sum(present)} values, differing: {wrong}")


def fail_to_log(record):
    raise RuntimeError("injected logging failure")


def dropped_without_close():
    """A connector that goes away with work queued still stores it and closes."""
    from tidehunter_lmcache import TideHunterConnector

    with tempfile.TemporaryDirectory() as directory:
        data = bytearray(content(99, 8 << 20).numpy().tobytes())
        connector = TideHunterConnector(native_path=directory)
        connector.submit_batch_set(["kept"], [memoryview(data)])
        del connector
        # Opens only if the drop closed the database.
        connector = TideHunterConnector(native_path=directory)
        out = bytearray(len(data))
        connector.submit_batch_get(["kept"], [memoryview(out)])
        done = []
        while not done:
            assert wait_eventfd(connector.event_fd(), timeout=60), "no completion"
            done = connector.drain_completions()
        connector.close()
    expect(done[0][1] and done[0][3] == [True] and out == data, "stored by a drop")


def main():
    phase, spec = sys.argv[1], sys.argv[2]
    buffer = torch.empty(2 * TOTAL, dtype=torch.uint8)
    config = parse_args_to_l2_adapters_config(argparse.Namespace(l2_adapter=[spec]))
    adapter = create_l2_adapter(
        config.adapters[0], l1_memory_desc=create_l1_memory_desc(buffer, 1)
    )
    keys = make_object_keys(PER_SIZE * len(SIZES), model_name="check-model")
    absent = make_object_keys(2, model_name="check-model", key_offset=10_000)
    source, target = objects(buffer, 0), objects(buffer, TOTAL)
    # The last key of every size is deleted.
    deleted = [index % PER_SIZE == PER_SIZE - 1 for index in range(len(keys))]
    kept = [not gone for gone in deleted]
    try:
        if phase == "store":
            for index, obj in enumerate(source):
                obj.raw_data.copy_(content(index, obj.raw_data.numel()))
            expect(store(adapter, keys, source), f"store {len(keys)} keys, {TOTAL} bytes")
            check_load(adapter, keys, target, [True] * len(keys), "after store")
            expect(lookup(adapter, absent) == [False, False], "absent keys are not found")
            expect(load(adapter, absent, target[:2]) == [False, False], "absent keys do not load")
            # A 1 MiB key into a 64 KiB buffer: refused, buffer untouched.
            # The connector logs it; a failing log call must not eat the
            # completion.
            logger = logging.getLogger("tidehunter_lmcache")
            logger.addFilter(fail_to_log)
            expect(
                load(adapter, [keys[PER_SIZE]], [target[0]]) == [False]
                and bool((target[0].raw_data == 0xEE).all()),
                "a buffer of the wrong size is refused and left alone",
            )
            logger.removeFilter(fail_to_log)
            dropped_without_close()
            adapter.delete([key for key, gone in zip(keys, deleted) if gone])
            check_load(adapter, keys, target, kept, "after delete")
        elif phase == "reload":
            check_load(adapter, keys, target, kept, "after restart")
        else:
            raise SystemExit("phase is store or reload")
    finally:
        adapter.close()
    print(f"check={phase} failures={len(failures)}")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
