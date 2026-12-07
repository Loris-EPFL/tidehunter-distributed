# KV-cache workload recipe

The KV-cache recipe measures the LLM KV-cache fetch pattern: batches of
scattered small-block reads with a small native-tier write tail. It is a
composition of existing `RunConfig` fields; no new workload kind exists.
`kv-cache-example.json` is the reference config: native backend, value
class A, batch width 64, Zipf 0.99, a 97/3 read/write mix, and a 60-second
duration-bound measurement window.

The example runs on the `native` backend so it is standalone-runnable. A
distributed cell keeps every workload, execution, and phases field and
swaps `backend` for the prepared Tidehunter owner configuration that the
campaign or lab layer builds. With `put_batch=0` the stock owner batch
limits admit both value classes: the encoded two-entry qualification batch
stays below the default 320 KiB even at 65536-byte values.

## Field mapping

| Recipe knob | RunConfig field | Recipe value |
|---|---|---|
| Value class A / B | `dataset.value_size` | `4096` / `65536` |
| Value class C (1 MiB) | — | not admitted; the admitted value sizes stop at 65536 |
| Batch width N | `workload.mix` + `workload.batch_size` | N=1: `read`; N in {8, 64, 512}: `get_many` with `batch_size=N` |
| Key distribution | `workload.distribution` | `uniform` or `{"zipf": {"exponent": theta}}`, theta in (0, 2] |
| Read/write ratio | `workload.mix` weights | weights count API calls; `{"get_many": 97, "put": 3}` is 97% batch reads |
| Native-tier writes | `backend.options.durability_tier` | `native`, the Tidehunter default |
| Bounded outstanding work | `execution.queue_capacity` | caps every in-flight call, reads and writes together |
| Reader callers | `execution.concurrency` | 1, 4, 16, 64 |
| Duration-bound cell | `phases.measurement_seconds` | closed loop only; `measurement_operations` stays the hard ceiling above the window |
| Checksum validation | runner oracle | every read is compared with the recorded value fingerprint; a mismatch is a `wrong_value` outcome |

## Dataset sizing

`dataset.keys * dataset.value_size` must fit `limits.max_bytes`, and
`dataset.keys` must fit `limits.max_keys`.

- Desktop ~20 GiB, class A: 5242880 keys. This fits the stock 10M-key and
  64 GiB limits.
- GCP 100 GiB, class A: 26214400 keys. Raise `limits.max_keys` above the
  stock 10M and `limits.max_bytes` above the stock 64 GiB.
- Class B at ~20 GiB: 327680 keys.

## Reported metrics

- Per-op and per-batch latency: `summary.json` `distributions`, keys
  `measurement.<operation>.api.<outcome>`, with p50/p90/p99/p999 upper
  bounds. The `samples.csv` rows are authoritative for exact quantiles.
- Per-block amortized cost: `measurement.<operation>.api_per_key.<outcome>`,
  recorded only for multi-key calls. Each sample contributes
  `api_ns / logical_keys`, truncated to whole nanoseconds. It is the batch
  completion cost amortized over its blocks, not a per-key latency.
- ops/s, logical keys/s, and MB/s: derived by the campaign summary from the
  raw rows (`success_calls_per_second`, `success_logical_keys_per_second`,
  `success_value_mib_per_second`). The crate does not restate rates.

## Lab scheduling

The two c16 batch-64 arms in perflab `_cell` conventions. `perflab.py` is
owned by the lab layer and is not edited here:

```python
KV_CACHE_MIX = mix(get_many=97, put=3)

_cell("kvcache-a-b64-c16", profile="read-many", batch=64, concurrency=16,
      value_size=4096, keys=262144, mix=KV_CACHE_MIX, measurements=131072,
      durability_tier="native", native=None)
_cell("kvcache-b-b64-c16", profile="read-many", batch=64, concurrency=16,
      value_size=65536, keys=16384, mix=KV_CACHE_MIX, measurements=8192,
      durability_tier="native", native=None, owner_wal_bytes=1024 * 1024**2)
```

Notes:

- `_distributed_job` pins `distribution` to `uniform`. The Zipf arm needs a
  lab passthrough or a direct campaign job; `make_run_config` forwards
  `workload.distribution` unchanged.
- perflab cells are count-bound. The 60-second duration-bound form is a
  campaign job carrying `measurement_seconds` with an operation ceiling
  above what the window can offer.
- `TH_LAB_KEYS` overrides each cell's `keys`; unset, the cell value applies.
- Class B keeps 16384 keys and a 1 GiB owner WAL file, matching the 64 KiB
  cells of the extended matrix, so one owner's WAL stays inside its file.
- Each arm reads about 32x its dataset in key reads (calls x batch width).