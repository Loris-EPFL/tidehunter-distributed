# LMCache backend on distributed TideHunter

A connector for [LMCache](https://github.com/LMCache/LMCache)'s
`native_plugin` L2 adapter (multiprocess server, pinned to 0.5.9). KV cache
objects go through host memory: LMCache's L1 buffer, the coordinator in the
LMCache process, and standard NVMe-oF to the storage processes. No engine
change; only the public `tidehunter::distributed::sui::Db` API.

One database per LMCache server. Servers do not share hits.

## Build

Linux only (the engine uses io_uring and NVMe-oF). This directory is its own
cargo workspace.

```sh
cd integrations/lmcache
cargo build --release --features python
cp target/release/libtidehunter_lmcache.so <dir on PYTHONPATH>/tidehunter_lmcache.abi3.so
```

The module needs CPython 3.11 or newer. Its one new dependency is PyO3 0.30.1
(MIT OR Apache-2.0).

A release build aborts on a Rust panic, as the engine's builds do. A panic ends
the LMCache process.

## Configure

```json
{"type": "native_plugin",
 "module_path": "tidehunter_lmcache",
 "class_name": "TideHunterConnector",
 "adapter_params": {"database_dir": "/var/lib/th/authority",
                    "remote_config": "/etc/th/remote.yaml"},
 "max_capacity_gb": 500}
```

| `adapter_params` | Default | Meaning |
|---|---|---|
| `database_dir`, `remote_config` | | Coordinator authority directory and the engine's `RemoteDatabaseConfig` (YAML) |
| `native_path` | | Instead of the two above: the single-node engine in this process |
| `workers` | 4 | Threads that run requests |
| `queue_depth` | 1024 | Waiting requests; above it a request fails at once |
| `chunk_bytes` | 64 MiB | Value bytes of one engine call; a larger value goes alone |
| `reclaim_after_deletes` | 1024 | Ask the engine for a relocation pass after this many deleted keys; 0 never |

Storage processes and the coordinator configuration are the engine's own. The
limits that large values need are in `src/profile.rs`; `th-lmcache-lab prepare`
(feature `lab`) writes a three-owner configuration on 127.0.0.1 with them.

| Setting | Value here | Why |
|---|---|---|
| `storage.batch_limits.max_encoded_bytes` | 96 MiB | A value is in one batch; hard limit below 1 GiB |
| `storage.group_limits.max_encoded_bytes` | 96 MiB + 64 KiB | One frame holds one such batch |
| `storage.fragment_bytes`, `wal_file_bytes` | 256 MiB, 1 GiB | A frame stays in one fragment; space returns in files |
| `live_nvme.max_inflight_bytes` | 256 MiB | A recovery read takes twice a batch |
| `max_pending_bytes` | 512 MiB | A pending write is charged twice its size |
| `max_pending_read_bytes`, `read_memory_allowance_bytes` | 256 MiB, 1 GiB | |
| `read_cache_bytes` | 0 | LMCache holds its own copy in host memory |
| `index.frag_size`, `index.wal_file_size` | 128 MiB, 1 GiB | The defaults made each open take 10 to 19 s and 2 GB of memory |

The process needs root (NVMe-oF connect) and `ulimit -n` of 4096 or more.

## Behaviour

- Key: BLAKE2b-256 of LMCache's key string. The string is stored with the value
  and compared on every load. A lookup compares the hash only.
- A load succeeds only into a buffer of exactly the stored size.
- A request is split into engine batches of `chunk_bytes`. Each batch is
  atomic; a whole LMCache request is not. A store with a failed key removes
  the keys it did store, because LMCache records none of them then and would
  never evict them.
- A request must finish within LMCache's lock times (`write_ttl_seconds` 600,
  `read_ttl_seconds` 300): after that LMCache may reuse the buffer.
- Every failed key is reported in the completion, and logged by the module
  (logger `tidehunter_lmcache`), because LMCache reads only the flags.
- An engine error stops the database. Every later request fails until LMCache
  is restarted.

## Limits

- Largest value: about 96 MiB with the settings above; a larger one fails its
  key.
- Crash: a process crash keeps every acknowledged write that has no unfinished
  earlier write (`docs/distributed/DURABILITY_TIERS.md`, the single-node
  rule). With large values an unfinished write lasts longer, so a few
  acknowledged objects written just before a crash can be missing. For a cache
  that is a miss, never a wrong value.
- **Space after an LMCache restart is not bounded.** LMCache's eviction (LRU
  with `max_capacity_gb`) deletes what it knows. Its list is in memory: values
  stored before a restart are never deleted by LMCache and stay until the
  database is removed. The connector has no TTL.
- Space of deleted values returns through relocation, at most
  `index.relocation_max_reclaim_pct` (engine default 5) percent of the log per
  pass, and only while writes go on. Relocation copies live values again; its
  write amplification under LMCache's eviction is not measured.
- One replica: a lost storage disk loses the values on it.
- No sharing between LMCache servers, no direct GPU reads.

## Lab

`lab/` holds the desktop checks (correctness only):

```sh
~/th/run-slot.sh bash lab/desktop-step1.sh   # engine: large values, kills, relocation
~/th/run-slot.sh bash lab/desktop-step2.sh   # in LMCache: data check and bench l2
```

`cargo test --lib connector` runs the connector's tests without storage
processes.
