# Next-fleet campaign: distributed against single node

- Rounds: {{rounds}}
- Engine commit: {{engine_commit}}
- Package revision: {{package_revision}}
- Settings gate: {{settings}}
- RDMA interface byte counters: {{netdev}}

## How to read the tables

- Distributed: one coordinator and five owners (W1-a, W1-b, W2). Single node: one host (W3-a, W3-b, W2N). Machine type z4m-highmem-16, one local SSD each.
- Every run is shown, then the median and the range.
- Noise of a row: the 80th percentile of the difference between two runs of the same cell type on different machines, from the runs of 17 to 21 December (`next_fleet_noise.json`); the larger of the two arms. **The distributed noise is an upper bound:** the engine changed between most of those runs. Restore rests on one distributed and three single-node pairs, mixed single-node loads on two. Table "Spread within one cell" sets the repeated reads of round 1 beside it.
- "clear": the arms differ by more than twice the noise and, with two runs, the ranges do not overlap. "close": not so. "suspicious": the engine counters or the same cell contradict the value, it is far from the 21 December value, or it points the other way than the rest of its kind. A clear row from one run is one observation on one set of machines.
- Only close or suspicious rows that carry a claim are repeated (see Repeat list). A claim row names both arms' range. p99.9 is shown and carries no claim.
- A workload that one arm did not run is not comparable (see Skipped workloads).
- A cell whose distributed opens took NVMe queues below the configured ones, to fit the RDMA device's registrations, is not comparable.
- Each paper workload is one client process: reopen, a 30 s gap, a measurement, close. Throughput and latency cover the measurement only.
- Mixed workloads have one latency distribution; reads and writes are not split.

## Repeat list

{{repeats}}

## Spread within one cell

Percentages are the difference of the two runs of one read in one cell (round 1), and the past-run noise of single reads.

{{within_cell}}

## Throughput and latency

{{table_throughput}}

{{figure_throughput}}

{{table_p50}}

{{table_p99}}

{{figure_p99}}

{{table_p999}}

## CPU

Coordinator and single node: process CPU of the whole client process (reopen, gap, measurement, close), divided by the operations of the measurement. Owners: CPU of the owner units over the same process, from the unit counter before and after it.
Not comparable: the owners' kernel NVMe target threads are not charged to the units, so the distributed total is a lower bound.

{{table_cpu_total}}

{{figure_cpu_total}}

{{table_cpu_coordinator}}

## Memory

Not comparable: the distributed arm has six hosts; page cache is not in these numbers.

{{table_memory_client}}

{{table_memory_owner}}

## Bytes written per user byte

Engine bytes: distributed counts block writes over the fabric (with page padding and rewrites of the last page) plus the coordinator's local index log; single node counts the bytes appended to its logs (records and index, no padding). Compare the block device table for what the SSDs saw.

{{table_engine_bytes}}

{{table_device_bytes}}

## Payload bytes over the fabric, from the engine

Single node: 0 by design. Control messages on the TCP channel have no byte counter in the engine; they are counted as requests only.

{{table_fabric_write}}

{{table_fabric_read}}

{{table_fabric_requests}}

Cross-checks from the network hardware cover the whole client process, including reopen, not only the measurement.

{{table_netdev}}

{{table_irdma}}

{{table_in_rdma_reads_per_write}}

## Reopen

{{table_reopen_s}}

## Sui restore (W2 against W2N)

Reopen of the restored stores is not run for mainnet epoch 1287 (protocol version above the fork's maximum). The engine's live fabric byte counters are not exported by the Sui adapter, so the restore has no engine payload count.
CPU: the restore tool's process (with the sampler's short `du` runs) and, distributed, the owner units.

{{table_restore_s}}

{{figure_restore_s}}

{{table_ingest_s}}

{{table_backfill_s}}

{{table_verify_s}}

{{table_cpu_s}}

{{table_tool_cpu_s}}

{{table_tool_rss}}

{{table_owner_rss}}

{{table_device_written}}

{{table_netdev_gb}}

## Skipped workloads

The campaign stops the remaining write cells of a group once a reopen exceeds 200 s.

{{table_skipped}}

## Questions this data cannot answer

1. How does the distributed arm compare at the same total hardware? Six hosts run against one.
2. What happens with replication or an owner failure? Every value has one copy.
3. How do the arms compare against other stores? Only TideHunter runs.
4. How do latency and throughput split between reads and writes in mixed workloads?
5. How much CPU do the owners' kernel NVMe target threads use?
6. What do control messages cost in bytes and time? Only their count is measured.
7. How do the arms behave beyond the data sizes and the 60 s measurement windows used: relocation and compaction over hours, a nearly full disk?
8. Is the difference stable across machine types, fabrics and regions? One machine type and fabric ran.
9. How long does a restored node take to reopen and serve? Not run for this epoch.
10. How fast is a Sui node on top of either arm at execution? Only the restore runs.
