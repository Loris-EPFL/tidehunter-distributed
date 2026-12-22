# Distributed-KV comparison

`local.py` and `campaign.py` remain a **local-only research harness**. The separate
`cloud_layout.py` interface below prepares external servers on admitted physical
hosts; it does not launch AWS resources or orchestrate a network deployment.
The application boundary is the `kv-research` Rust binary and its real native/TCP, RocksDB/BlobDB,
TiKV RawKV, Cassandra CQL, FoundationDB, Valkey Cluster TCP/RDMA, Garnet and Apache Kvrocks adapters. The common contract and native
WAL restrictions are in [the comparison protocol](../../docs/distributed/KV_COMPARISON_PROTOCOL.md).
Transport selection is explicit and provider-neutral. Tidehunter runtime kind
is `tidehunter`; `Transport` defaults to TCP or accepts structured OFI
configuration. Historical case names remain report identities, not runtime
aliases. See [adapter transport mapping](../../benchmarks/kv-research/ADAPTERS.md#tidehunter-transport-adapters-and-external-owner-preparation)
and the [comparison protocol](../../docs/distributed/KV_COMPARISON_PROTOCOL.md#transport-configuration-and-evidence)
for canonical JSON, per-host selectors, security matching, and evidence rules.
Do not interpret a software-provider FI_READ control as hardware proof or claim
EFA/verbs qualification without actual provider metadata and measured hardware.

Run from the repository root. The local lifecycle helper uses the Python standard library; campaign/CI tools need the pinned PyYAML and boto3 environment, and plotting also needs matplotlib.
Linux Docker Engine with Compose v2 is required; host networking and distinct
loopback addresses are deliberate. Docker Desktop is not supported by this layout.
The local helpers require no credential, OIDC role, cloud account, subscription or paid workflow.

The Tidehunter-only M3 selections are `nvmeof_m3_t1` (4 or 16 logical owners
on one owner VM), `nvmeof_m3_t2_2` (two owner VMs), and `nvmeof_m3_t2_5`
(five owner VMs). Each uses one coordinator. Co-located owners share one flat,
case-specific hashed systemd slice with a host-wide CPU and memory cap; process
monitoring reads each service's actual `ControlGroup`. Cleanup stops all owners
before removing only that slice's configuration. Read-memory allowances are
read-path limits, not budgets for the retained coordinator index and history.
Selections contain11/8/11 cases. Each case starts a fresh owner set and admits
all its owners concurrently (at most16 processes), with95s per owner plus5s
planning margin for the set. Client deadlines are six times preload, warmup,
window and28s fleet-derived overhead, rounded up with a180s floor. The reviewed
two-hour budget test includes admission, qualification cleanup, preparation and
export. Redundant c256 cells and three T2-5 repeated c16 cells were removed;
every topology, operation and value size remains represented.

`nvmeof_contracts_crossing` keeps the 34 reviewed `nvmeof_contracts` jobs and
appends one instrumented synchronous leased-write case (`G22W`). It uses
128 MiB fragments, 256 MiB owner WAL files and 16,384 measured 64 KiB puts.
The optional `owner_wal_file_bytes` applies to both owner and coordinator
storage configuration; reports show the effective size. The combined reviewed
spec is `sui_nvmeof_with_contracts_crossing` (35 KV cases and four Sui cells).
The existing selection and its matrix hash do not change.

`nvmeof_contracts_crossing2` retains those 35 jobs and appends the same `G22W`
file-crossing workload with the owner tier `native` (page-cache acknowledgement).
Both crossing cases retain their full write timelines. The combined reviewed spec
`sui_nvmeof_with_contracts_crossing2` has 36 KV cases and the same four Sui cells
(40 cases total). All earlier selections, case IDs and pins remain unchanged.

`sui_nvmeof_harness_synchronous` is a reviewed Sui-only retry specification:
no KV selection or jobs; only owner RPC verbs and live NVMe/RDMA, in that order,
with contract `harness`, owner tier `synchronous`, and owner WAL `engine_default`.
These are r01 and r02 in the retry (r03 and r04 in the original four-cell suite).
The fixture, export mode, queue geometry and deadlines match `sui_nvmeof_compact`.
Admission compares the complete specification, not a KV matrix hash; all existing
specifications and matrix pins remain unchanged.

Owner WAL prewrite (`NodeConfig.wal_prewrite`) is on by default in the engine.
For an owner stream it preallocates (`fallocate`) external (live NVMe-oF) WAL
files early: the first file when the owner creates a stream, later files with
the lookahead maps. When false, a file is allocated when it is first prepared
for a lease. No setting writes zeros to a whole file, and a recovered stream is
never written. The synchronous tier fills each fragment before its grant; the
native tier never fills. The key is always serialized; an absent key means on,
and opting out requires an explicit `wal_prewrite: false`. The harness keeps
historical selections reproducible: the controller writes each owner launch's
value from the case's `owner_wal_prewrite`, and a case that does not set it gets
an explicit `wal_prewrite: false` (the legacy behaviour). Cases that set
`owner_wal_prewrite: true` select early allocation (today the `prewritten` arm
of `nvmeof_p9_write_engine`; its `file` arm sets `false`); new selections must
set it explicitly. `validate_launch` rejects a launch without an explicit
boolean or one that differs from a case that sets the value.
`local_multiowner_check.py` turns the key on by default (`--no-wal-prewrite`
opts out; `--wal-prewrite` is still accepted), and
`local_dry_run.py --wal-prewrite`/`--no-wal-prewrite` overrides a case that does
not set the value. The CI kernel NVMe/TCP proof runs a gating
`--no-wal-prewrite` pass, then a gating `--wal-prewrite` pass.

For the NVMe-oF write-engine selections, `nvmeof_path.py` exports the scalar
controls in `puts.csv` (`G35W`) and `reads.csv` (`G35R`). Each `replays.csv`
row (`G35S`) is one case: `concurrency` is the number of read callers and `K`
is the planned pipeline depth (1 when omitted by the older matrix).
`commit_*` and `get_*` are separate measurement-window API populations, not
the synthetic job's `put`/`read` mix. Both API rates and mean in-flight values
use the replay's own elapsed time. `checkpoints_per_second` measures trace
repetitions, not full-node Sui checkpoint processing.

## Linux page-cache owner branch

On `experiment/linux-pagecache-nvme-rdma`, the coordinator value cache remains,
but owner application value caches and long-lived registered-value grants are
removed. Ordinary record reads use buffered native WAL I/O; eligible sealed
exports can instead use file-backed Linux NVMe/TCP or qualified NVMe/RDMA with
verified `buffered_io=1`. Initiator direct I/O does not disable target page cache.
Active plans exclude the retired cache/grant cohorts; older descriptions and
retained results below document historical experiments.

Focused first-touch cases evict OS cache on all hosts after verification and
before measurement, including buffered targets; repeat-read cases leave it
intact. Neither setting proves per-call RAM or SSD service. Transport and target
policy receipts, boundary counters and scoped device observations remain distinct.
See the archived implementation and hardware qualification limits (tag
`archive/multi-design-*`, `docs/distributed/LINUX_NVME_OF_READ_BACKEND_2026-10-31.md`).

The historical `standard-with-nvmeof` matrix is a sealed-read experiment.
`standard-with-live-nvmeof` is a distinct combined plan that also schedules
live NVMe cases with the same primary workloads as TCP. Sealed first-touch and
repeat-read controls remain separate and cannot establish live write behavior.
Live admission requires physical write/read/fence/recovery qualification and
per-route I/O evidence; it currently fails closed until that evidence and the
live runtime interface are available. See [manual GCP campaign](../gcp-rdma/setup.md)
for the bounded fleet and cost policy.


## Remote read and write analysis

`remote_rw.py` reports Native and one-owner TCP and verbs read/write cases,
device qualification, and separate network and SSD floors for one export.
From the repository root, run:

```sh
python -B experiments/kv-comparison/remote_rw.py --export EXPORT --report REPORT --output OUTPUT
```

`EXPORT` contains `matrix.json` and the exported case artifacts; `REPORT`
contains the `comparison.json` produced by analysis. The output directory
contains `remote_rw.md` and `latency_vs_size.csv`, `latency_vs_concurrency.csv`,
`throughput_vs_concurrency.csv`, `cold_vs_warm.csv`, `floors.csv`, and
`parity_matrix.csv`. Each CSV has columns `case_id`, `arm`, `transport`, `group`,
`size_bytes`, `readers`, `writers`, `repetition`, `n`, `mean_us`, `p50_us`,
`p99_us`, `calls_per_second`, `mean_inflight_calls`, `offered_calls`,
`unsuccessful_calls`, `floor_contract`, `status`, `error`, `read_lanes`,
`native_shards`, `durability_tier`, and `native_durability`.

The parity gate checks the workload and full grid using the campaign validator;
it does not emit a ratio for an unmatched pair. Cold cases require a qualified
receipt and at least 0.9 device reads per successful call; this is a proxy, not
proof of device service. Repetitions are not pooled, and separately sampled
floors are not subtracted from API latency.

## Compact fabric A/B analysis

`fabric_ab.py` reports per-case warm transport and polling comparisons and cold
owner-RPC versus NVMe-oF reads from one compact campaign export. Run from the
repository root:

```sh
python -B experiments/kv-comparison/fabric_ab.py --export EXPORT --report REPORT --output OUTPUT
```

`EXPORT` supplies `matrix.json` and case artifacts; `REPORT` supplies the
`comparison.json` analysis. The output contains `fabric_ab.md`, `ab_warm.csv`,
`ab_pairs.csv`, `cold_fabric.csv`, `cold_pairs.csv` and `parity_matrix.csv`.
Case tables include the arm, security and polling policy, size, readers,
repetition, latency, throughput, client and owner CPU cores, CQ idle-wait
delta, device-read qualification and status. Pair tables include the matched
case identities, mean ratio and both CPU values and differences. The campaign
validator gates ratios on matching workload cells. Cold cases require qualified
device evidence and at least 0.9 device reads per successful call; NVMe-oF
also requires qualified route and sealed-read accounting. Missing evidence is
not zero and repetitions are not pooled.

Busy denotes user-space spinning, not kernel busy poll; the coordinator read
driver also spins. CPU cores are process-cgroup CPU seconds divided by elapsed
seconds: the hosts are sampled separately and the intervals include gate
overlap. Owner cores may exclude kernel nvmet workers outside the cgroup.

## Measurement read evidence

The runner and backends produce `result/measurement-read-evidence.json` with
start and end observations around the measured workload: start is quiescent after
warmup/aging and the measurement gate; end is after measured requests drain,
before postqualification and the completion gate. Attempt and drain status are
explicit when a phase fails. Tidehunter no longer samples per-owner read-executor
counters: the producer lists the `owner_executor` group in the top-level
`retired_groups` field, a reader records a declared absent group as explicitly
unavailable, and an undeclared absent or malformed group still fails admission.
Archived evidence that carries `owner_executor` counters remains admissible.
Monotone per-counter deltas and nonmonotone gauges are reported separately;
availability and resets are explicit and missing values are never filled with
zero. Logical WAL reads are not evidence of physical NVMe access.

The current comparison suite passed 390 tests with 4 explicit skips; the
observability suite passed 97 tests. These checks do not establish cluster performance.

## Scope and evidence limits

* `distributed` is the default: multiple actual database processes, explicitly
  recorded replication and ownership, **one physical machine and shared SSD**.
  Logical process zones/racks are not independent failure domains. This does not
  prove cloud latency, independent-NVMe scaling, HA or network-partition behavior.
* `qualification` is an explicitly named smaller API-functional layout: one PD +
  one TiKV (RF1), one Cassandra (RF1), or one FDB process (`single`). The PR workflow
  uses this layout and `qualification_only=true`; no performance claim is valid.
* Native Tidehunter default append acknowledgement is not replicated/disk-fsynced
  commit. Current distributed Tidehunter retains bounded history without physical
  WAL reclamation. Aging is a **finite operation count**, never a claim of sustained
  steady state. Do not merge durability/consistency, native cache-hit, network API,
  physical-I/O or differently instrumented populations.
* Common operations replace complete opaque values; this is not a stock YCSB
  ten-field partial-update test. Read-many latency is a complete ordered group,
  not latency per key. Unsupported atomic batches are errors, not emulated atomicity.

## Pinned releases and resource budgets

`local.py` pins immutable registry index digests in addition to readable release
versions. Startup retains platform-specific local image IDs and RepoDigests in
`images.json`; no floating `latest` tags are used. Release selection consulted
[TiKV 8.5.4 LTS release notes](https://docs.pingcap.com/tidb/stable/release-8.5.4/),
[Apache Cassandra latest GA 5.0.9](https://cassandra.apache.org/_/download), and
[FoundationDB releases](https://github.com/apple/foundationdb/releases): 7.3.77 is
non-prerelease; 8.0.0/7.4.x were marked prerelease when selected, and
[Valkey 9.0.7](https://github.com/valkey-io/valkey/releases/tag/9.0.7) is the pinned
security release for the TCP integration. Upgrade pins and clients together, then
rerun qualification; never silently substitute another image.

Garnet 2.2.5 and Apache Kvrocks 2.17.0 are also pinned by immutable image digest.
Their current configuration, qualification evidence and comparison boundaries
are in [the industry comparator section](#garnet-and-kvrocks-industry-comparisons).

| Role | Distributed count | Hard per-process/container CPU / RAM cap | Effective policy |
|---|---:|---|---|
| TiKV PD controller | 1 | 1 CPU / 512 MiB | single PD controller, no PD HA claim |
| TiKV storage | 3 | 2 CPU / 1536 MiB | RF3, distinct logical `zone` labels; Titan on; 256 MiB shared block cache per store |
| Cassandra storage+coordinator | 3 | 2 CPU / 1536 MiB | SimpleStrategy RF3, durable_writes=true, dc1, distinct logical racks; 512 MiB JVM heap, 256 MiB direct-memory cap and two GC/application processors |
| FDB combined roles | 3 | 1 CPU / 768 MiB | double redundancy (RF2), three coordinators/zones; SSD engine; 512 MiB server memory and 128 MiB cache; actual recruited roles retained |
| Valkey Cluster TCP primaries | 5 | 2 CPU / 1536 MiB | RF1, no replicas; 1024 MiB maxmemory per primary, noeviction; AOF appendfsync=always, no-appendfsync-on-rewrite=no; RAM-resident GET |
| Garnet primaries | 5 | 2 CPU / 1536 MiB | RF1; SSD hybrid log, bounded read cache, AOF commit frequency 0 and commit-wait; recovery and background maintenance enabled |
| Apache Kvrocks primaries | 5 | 2 CPU / 1536 MiB | RF1; RocksDB WAL enabled, synchronous writes; bounded block caches and memtables; automatic compaction enabled |
| Rust workload/client (including native/TCP coordinator and owner descendants) | 1 owned process group | 2-CPU inherited affinity / 2048 MiB aggregate sampled RSS budget | independent wall deadline; per-process RSS/CPU sampled every 250 ms, **not** a hard memory cgroup |
| Monitoring | campaign collector cohosted on controller; separate local mode optional | see [monitoring guide](observability/README.md) for hard caps | explicit observer placement; not off-host or proven overhead-neutral |

The primary `tidehunter_tcp` cell has one client/coordinator plus **five actual
owner processes** (six total), not five independent full database indexes. They
inherit one shared two-CPU affinity mask and the aggregate sampled 2048 MiB RSS
budget; there is no per-owner hard memory cgroup in this local TCP fixture.
RF1 Value-WAL persistence, authenticated TLS and bounded retained history remain
different contracts from plaintext replicated comparators. Raw metadata retains
those distinctions; the report must not imply equivalent durability or security.

An explicitly selected local software-OFI profile can need more aggregate RAM:
RxM allocates provider buffers per endpoint, outside the application slot
limits. The task-owned six-process transport qualification used 4,096 MiB,
sampled 2,281,836,544 aggregate RSS bytes and observed no swap-in/out increments.
This is not a larger default CI budget, a cloud per-host budget change, or a
software/hardware performance result. See the
[pinned source and local evidence](../../tidehunter-fabric/DESIGN.md#local-qualification-27-october-2026).

TiKV total hard server caps: 7 CPU / 5 GiB; Cassandra: 6 CPU / 4.5 GiB;
FDB: 3 CPU / 2.25 GiB; Valkey, Garnet or Kvrocks: 10 CPU / 7.5 GiB each.
Add client and optional monitoring, the Docker daemon,
OS/page cache and image storage; CPU quotas are maxima, not dedicated reservations.
External qualification uses one data node with the same per-role caps, except
Garnet and Kvrocks always exercise five actual primaries, even in qualification
layout. Tidehunter/TCP still starts its five owned processes. Only one backend
stack runs at a time.
Tiny API data are appropriate for hosted CI, not saturation.
The larger default working set is 65,536 keys, not a claim that it exceeds RAM.
For a genuine memory-pressure profile explicitly increase keys within all admitted
byte/disk bounds and report observed cache/RSS/I/O rather than label it cold by size.
At least 4 GiB free disk is required to start; Docker storage is shared and image
layers remain cached. No global Docker prune is performed. Results retain compact
inputs/seeds/source snapshots and raw metrics, not database-volume copies.
After the supervised process group exits, native/TCP/embedded cells remove only
their generated `run_dir/database` tree, retaining TCP process evidence and all
raw result/provenance artifacts. Deletion failure is a failed cleanup receipt,
not successful completion; no unrelated directory is removed.

## Prepare and build explicitly

```sh
python3 experiments/kv-comparison/local.py prepare-fdb --prefix "$HOME/.local/kv-fdb-7.3.77"
export FDB_CLIENT_LIB_DIR="$HOME/.local/kv-fdb-7.3.77/lib"
export FDB_CLIENT_LIB_PATH="$FDB_CLIENT_LIB_DIR"
export LD_LIBRARY_PATH="$FDB_CLIENT_LIB_DIR:${LD_LIBRARY_PATH:-}"
export LIBRARY_PATH="$FDB_CLIENT_LIB_DIR:${LIBRARY_PATH:-}"
cargo build --locked --release -p kv-research --features tikv,cassandra,foundationdb,rocksdb,valkey-tcp
python3 -m unittest discover -s experiments/kv-comparison -p 'test_*.py'
```

FDB's Rust binding selects API 730 and links the actual matching 7.3.77
`libfdb_c.so`. The helper copies it from the **digest-pinned** official image into
an explicit user-owned prefix, retaining image/version/API/canonical library path
and SHA256/Blake2b-512 in `client.json`. It does not install packages, change `/usr`, run a server, or use
sudo. An existing library is never overwritten; a requested FDB campaign without
that explicit prefix fails clearly. Native build dependencies must be prepared
explicitly: on Ubuntu, `sudo apt-get install build-essential pkg-config clang
libclang-dev cmake protobuf-compiler libssl-dev libfontconfig1-dev ca-certificates
openssl bzip2`. Protobuf/TiKV code generation needs `protoc`; FoundationDB bindings
need libclang; RocksDB additionally builds its native C++ source. CI installs and
retains the package/protoc/clang versions explicitly. Linking or
server-version/configuration failure is not an acceptable skip. Apache Cassandra,
TiKV and FDB are Apache-2.0 servers; relevant Rust dependencies are MIT/Apache-2.0.
No Scylla server image/free-tier license is substituted for Cassandra.

For FDB admission and the supervised runner, the controller replaces
`LD_LIBRARY_PATH` with **only** the admitted library directory and removes
`LD_PRELOAD`/`LD_AUDIT`; it never appends ambient loader search paths. It checks the
actual mapped native library path and Blake2b-512 reported by the adapter against
admitted client metadata before accepting success, and rechecks the file bytes.
Existing matching SHA-admitted client receipts are enriched in campaign artifacts
with their canonical path/Blake2b-512 without overwriting the installed library.

## Start, observe readiness, reuse, export, clean

```sh
python3 experiments/kv-comparison/local.py start --backend tikv --layout distributed --state /tmp/kv-tikv
python3 experiments/kv-comparison/local.py ready --state /tmp/kv-tikv --timeout 180
# Repeating start with the exact same backend/layout/state reuses ONLY a ready owned stack.
python3 experiments/kv-comparison/local.py export --state /tmp/kv-tikv --output /tmp/kv-tikv-proof
python3 experiments/kv-comparison/local.py stop --state /tmp/kv-tikv
```

TiKV local readiness and the cloud coordinator's post-initialization admission
require healthy requested regions plus no PD running **or waiting** operators,
and the same region IDs, ranges, epochs, peers and leaders over at least five
seconds of repeated observations. `deployment.json` retains the first and last
region/operator observations; `probe-attempt.json` retains the latest attempt.
Errors and transitions restart the window; the existing readiness deadline still
applies. This is sampled control-plane evidence, not an atomic snapshot or a
promise that scheduling cannot occur later. Schedulers remain enabled, and no
client retries, persistence settings, workload counts or timed samples change.
The previous cloud admission could accept five-store coverage while scatter
operators were still active. The retained historical receipts did not capture
those operators, so they cannot establish whether this caused the 400 ms pause.

PD 8.5.4's [operator API](https://github.com/tikv/pd/blob/v8.5.4/server/api/operator.go)
lists running operators by default and supports the separate waiting kind through
its [handler](https://github.com/tikv/pd/blob/v8.5.4/pkg/schedule/handler/handler.go);
the [region API](https://github.com/tikv/pd/blob/v8.5.4/pkg/response/region.go)
exposes the routing metadata compared here. `tikv-client` 0.4.0 uses a
[2 ms exponential region backoff capped at 500 ms](https://docs.rs/crate/tikv-client/0.4.0/source/src/backoff.rs)
and [invalidates/retries region routes on relevant errors](https://docs.rs/crate/tikv-client/0.4.0/source/src/request/plan.rs).
That path is a possible mechanism, not evidence that the historical calls retried.

To qualify the real local RF1 API path after building the TiKV-enabled binary:

```sh
python3 experiments/kv-comparison/campaign.py --manifest experiments/kv-comparison/ci.json \
  --backends tikv --binary target/debug/kv-research --qualification --output /tmp/kv-tikv-qualification-new
```

The local qualification shares one host and SSD and does not establish cloud
performance or eliminate the historical event. The standalone lifecycle above
uses the distributed local layout (RF3); use `--layout qualification` for RF1.

The expanded local dry-run uses the real controller and fixture-scoped
resources on one shared kernel. Launch it from the checkout root with absolute
paths for the final release binary, its matching runtime and admitted libraries,
and the matching expanded matrix specification and order:

```sh
repo="$(pwd)"
docker run --rm --privileged --network=host --pid=host --cgroupns=host \
  --entrypoint nsenter \
  sha256:bc4b6f355966c200c7088d8a494b04cf162cd346542b89db6262d0794ca507ed \
  --target 1 --mount --root --wd -- \
  python3 -B "$repo/experiments/kv-comparison/local_dry_run.py" \
  --binary "$BINARY" --runtime "$RUNTIME" --libs "$LIBS" \
  --source-revision "$SOURCE_REVISION" --spec "$SPEC" --order "$ORDER"
```

This enters the host mount namespace without bind-mounting the host root and
uses the host cgroup namespace for exact Docker process admission. It requires
the fixture's Soft-RoCE setup, the pinned images and the packaged SPDK and
Valkey runtimes. It never drops global caches or traces physical devices;
physical tracing is not started and its receipt explicitly reports unavailable.
The five cohosted live kernel owners are skipped; a separate single-owner kernel
qualification exercises native and synchronous tiers. Soft-RoCE is not hardware
RDMA qualification, and the local run is not a cloud performance comparison.
Any unconfirmed teardown retains the fixture for proof-driven recovery.
Local Valkey port preflight permits reusable TCP TIME_WAIT sockets from a
previous owned cluster, but still rejects active listeners and verifies each
endpoint's process identity before issuing commands.
Local Tidehunter units set `FI_UNIVERSE_SIZE=6` for the six logical hosts.
Libfabric RxM otherwise sizes its internal completion queue for 1024 peers,
which exceeds Soft-RoCE's 32767-entry CQ limit. This local setting does not
change cloud provider configuration. The local library directory must contain
a verbs-enabled libfabric and an rdma-core ABI that matches the host's RXE
provider; a TCP-only build library is not sufficient.
Five local live SPDK daemons use disjoint two-CPU pairs, so this route requires
at least ten CPUs in the runner's affinity. A daemon startup failure quarantines
the run immediately; it cannot continue to later cases with retained daemons.
Sealed local SPDK targets also use disjoint CPU pairs. A failed owner teardown
quarantines the run before another case can replace its ownership state.
RXE can fail large registrations because its metadata needs contiguous kernel
memory. Such failures are local emulation limits, not cloud qualification failures;
the runner does not reduce SPDK memory or buffer pools to bypass them.


Replace `tikv` with `cassandra` or `foundationdb` for individual server reruns.
Use fresh state paths for fresh deployments; an existing stopped state is not
silently repurposed. `stop` removes only that receipt's Compose project containers
and volumes after checking their owner label. It never kills processes by port,
removes arbitrary names, or prunes unowned data. Failure leaves diagnostics and
owned state available for explicit `export`/`stop`; the campaign always cleans in
`finally`. Export or stop failures mark the controller receipt failed, retain every
cleanup reason, and propagate failure even if the Rust workload completed.
Cleanup still attempts exact-owned stop when export fails. Ctrl-C is also a
failure, not a successful shortened benchmark.

Readiness polls actual protocol/administrative observations until a bounded
startup deadline; no blind startup sleeps are evidence:

* TiKV: PD `/pd/api/v1/stores`, `/regions`, `/config/replicate`, `/version`;
  every requested store Up, every region has requested peers and a leader with no
  down/pending peers, each store's HTTP `/config` retained. Ownership/region count
  is whatever PD actually reports, not an invented uniform three-way split.
  RawKV client `pd_endpoints` uses `127.0.0.1:2379`; the separate administrative
  `pd_api_endpoints` explicitly uses `http://127.0.0.1:2379`. Bare host:port is not
  an HTTP URL. Stores use 20160–20162 and status 20180–20182.
* Cassandra: sequential bootstrap, successful CQL `system.local` query on each
  address, then each node's `nodetool status` must report the full exact UN set.
  CQL version/DC/rack/host ID/tokens are retained. Addresses are
  `127.0.0.11`, `.12`, `.13`, all port 9042. The owned `kv_comparison` keyspace
  uses actual SimpleStrategy RF1/RF3 and durable_writes=true; adapter validation
  checks effective keyspace settings and records actual consistency. Token/range
  ownership is in nodetool output; equal token counts do not imply equal bytes.
  Local-only JMX ports 7199–7201 are set through the final
  `-Dcassandra.jmx.local.port` property: the pinned image's `cassandra-env.sh`
  resets `JMX_PORT`, so setting only that environment variable is insufficient.
* FDB: explicit `configure new single|double ssd ...` via matching `fdbcli`, then
  `status json` must show database availability, requested process count,
  redundancy, version and distinct zone localities. Full observed roles,
  configuration/regions and storage statistics remain in deployment proof.
  Ports 4500–4502; the generated cluster file is the actual client input.

These queries plus Rust's pre/post sequential overwrite/read/delete/missing,
full-payload and ordered-group checks are the actual-server validation path.
A running container or printed config alone is insufficient. Unknown/unsupported
configuration and unavailable requested endpoints are errors, never green skips.
The default loopback ports must be free; no unowned deployment is stopped for you.

## Five-host external deployment contract

`cloud_layout.py` is a standard-library, **node-local** executable suitable for
SSM. It contains no AWS API access, SSH, remote Docker or network orchestration.
The caller admits/stages the fleet, starts nodes in order, collects receipts and
sets the overall experiment deadline. Requirements on every node are Linux Docker
Engine host networking, Python 3 with adjacent `local.py`, and util-linux
`findmnt`/`lsblk`. Administrative clients come from the same digest-pinned images
as the servers, not packages downloaded at runtime.

The fleet JSON uses `schema_version: 1`, a safe `run_id`, `region`,
`data_root: "/mnt/tidehunter-kv-comparison/<run_id>"`, `replication_factor: 1`,
`coordinator: {"instance_id": "...", "address": "10.x.x.x"}`, and five
ordered `nodes: [{"index": 0, "instance_id": "...", "address": "10.x.x.x"}, ...]`,
or one node for the compact focused layout. Five-node comparator builders
still require five nodes.
All host addresses and machine IDs must be distinct; physical addresses must be
RFC1918 IPv4. Declare `server_cpus`, `server_memory_mib`, `client_cpus` and
`client_memory_mib` (minimum 2 CPU/2048 MiB storage, 2 CPU/4096 MiB coordinator).
No credentials belong in this file. Each storage server receives the identical
declared hard Docker CPU/memory cap, including Cassandra's embedded coordination.
PD reserves 1 CPU/1024 MiB of the coordinator budget; FDB control reserves
1 CPU/2048 MiB. Plans explicitly subtract these from the remaining workload
allowance, rather than hiding controller cost. Cassandra coordinator CQL tools
are short-lived, 1 CPU/512 MiB and must not overlap a measured workload.
These external client/server connections are plaintext and unauthenticated;
admit only an isolated private fleet. RF1 provides no failover/HA, and the
different transaction and acknowledgement semantics must remain labeled.

Pure APIs are `build_plan(fleet, backend)`, `node_config(fleet, backend, index)`
and `backend_options(fleet, backend, root)`. `index=-1` is coordinator, `0..4` are
storage hosts; `root` is the **coordinator backend directory** containing
`fdb.cluster`, not the fleet data root. Plans contain exact Docker argv, generated
config file bytes, data binds, labels, budgets and Rust adapter options. TiKV
options distinguish RawKV PD endpoints from HTTP PD administrative URLs;
Cassandra supplies all five CQL endpoints; FDB names its actual cluster file.
Each node also includes fully specified lifecycle `actions` argv using inline
`--fleet-json` (an alternative to `--fleet FILE`), the emitting helper's Python
and script paths, and bounded probe settings. Generate those actions from the
staged helper path on the target host. `bootstrap-probe` deliberately omits the
full-ring flag; normal `probe` actions initialize on coordinator and require
cluster coverage on storage.
Startup resolves the exact digest locally first and pulls only if that immutable
image is absent; a cached, digest-admitted image does not require a registry
round trip on every restart.

Execute these commands on the corresponding host, never treating a printed plan
as readiness:

```sh
python3 experiments/kv-comparison/cloud_layout.py plan --fleet /run/fleet.json --backend tikv
# Every host, using its own --node-index (-1 for coordinator):
python3 experiments/kv-comparison/cloud_layout.py prepare --fleet /run/fleet.json --backend tikv --node-index 0
python3 experiments/kv-comparison/cloud_layout.py start --fleet /run/fleet.json --backend tikv --node-index 0
# After coordinator and all five stores have started, on coordinator:
python3 experiments/kv-comparison/cloud_layout.py probe --fleet /run/fleet.json --backend tikv --node-index -1 --initialize --timeout 300
# Every host, retaining node-local protocol, image, process/cgroup and disk proof:
python3 experiments/kv-comparison/cloud_layout.py probe --fleet /run/fleet.json --backend tikv --node-index 0 --cluster --timeout 120
python3 experiments/kv-comparison/cloud_layout.py export --fleet /run/fleet.json --backend tikv --node-index 0
python3 experiments/kv-comparison/cloud_layout.py stop --fleet /run/fleet.json --backend tikv --node-index 0
```

Preparation requires the address actually bind on that host and `findmnt` plus
`lsblk` identify a writable **instance-store NVMe**, not EBS merely named NVMe.
The admitted physical form is a direct NVMe filesystem, not a root/overlay or
unexamined RAID mount. Receipts retain host boot ID/hostname plus device
serial/model; the fleet controller must compare **distinct boot IDs across all
six hosts** and distinct storage-device serials before claiming independent
physical placement. Declared instance IDs alone are not that proof.
Every persistent server data/commitlog/TLog directory is an explicit bind below
`data_root/<backend>/coordinator|node-N/data`. Symlink/noncanonical paths and
nonempty unowned directories are rejected. Generated run/fleet ownership receipts
must match exactly. Stop checks the complete owner/run/backend/node label set
and exact container name before removing only those containers; it never prunes
Docker, removes foreign containers/volumes, or deletes retained data. Export is
`<node-directory>/export/evidence.json`; gather it **before** stopping. Stop
retains database data. Fresh backend blocks require the separate explicit
`reset-data` action on every host **after all six hosts have stopped**:

```sh
python3 experiments/kv-comparison/cloud_layout.py reset-data --fleet /run/fleet.json --backend tikv --node-index 0
```

Reset refuses even stopped owner-labeled containers, data borrowed by any other
local container, symlink roots/markers, and nested mountpoints. It empties only
the exact admitted `data/` bind, never follows contained symlinks, invalidates
`initialization.json` before mutation, and retains configuration and exports.
The bounded maintenance tool uses the digest-pinned Cassandra image's `find`,
network disabled, 1 CPU/256 MiB, and only that data directory writable; database
files owned by container root/Cassandra need no host `sudo` workaround.
`reset.json` is `resetting` until actual emptiness is checked, then `reset`;
a partial deletion is not a fresh-deployment receipt. The caller must enforce
fleet-wide stop because this node-local helper cannot inspect other machines.
Restart and initialize again, then preload the same declared physical keyspace;
do not accumulate unrelated namespaces and label reused physical data fresh.

Readiness has bounded command/HTTP calls and a bounded polling deadline (1–900s).
Success is JSON `status: "ready"` with `proof.scope` (`node` versus `cluster`);
deadline or admission errors return nonzero with JSON `status: "failed"`.
Initialization and partial split/scatter attempts are preserved separately:

* **TiKV 8.5.4:** one PD on coordinator, five private-address stores, RF1 with
  one whole-keyspace `pd/default` RF1 voter placement rule, validated from actual
  `/config/rules`. Placement rules **must be enabled**: pinned PD
  [scatter `allowLeader`](https://github.com/tikv/pd/blob/v8.5.4/pkg/schedule/scatter/region_scatterer.go)
  needs a real rule fit, even when the ordinary RF scheduler can operate without
  rules. `/config/replicate` encodes these booleans as JSON strings.
  Coordinator `probe --initialize` submits only missing members of 19 evenly
  spaced hexadecimal RawKV split boundaries, then calls `/regions/scatter`.
  Admission uses observed boundaries/ownership, not a response percentage that
  becomes zero on an already completed retry. Region merging is disabled.
  Final admission requires at least 20 healthy single-peer regions, every exact
  store Up, and all five hosts represented among actual leaders/peers.
  The actual store config must show `raft-kv`, API1, explicit Raft Engine/data
  paths, `store-io-pool-size=1`, and `max-apply-unpersisted-log-limit=0`.
  There is **no `raftstore.sync-log` option in 8.5.4**. The pinned
  [write worker](https://github.com/tikv/tikv/blob/v8.5.4/components/raftstore/src/store/async_io/write.rs)
  synchronizes Raft writes before persistence notifications; disabling
  unpersisted application prevents the default 1024-entry early-apply window
  ([peer configuration](https://github.com/tikv/tikv/blob/v8.5.4/components/raftstore/src/store/peer.rs)).
  This is runtime configuration plus version-pinned source evidence, **not**
  a physical power-loss test or observation of every fsync. It does not claim
  identical live bytes or performance from a five-process count. Endpoints
  and hex encoding follow the
  [PD v8.5.4 API](https://github.com/tikv/pd/blob/v8.5.4/server/api/region.go).
* **Cassandra 5.0.9:** start storage nodes **sequentially**, checking each with
  `probe` (without `--cluster`) before starting the next. Each has one explicitly
  evenly spaced Murmur3 token, a private listen/broadcast/RPC address and a
  distinct rack. Coordinator `probe --initialize` creates the RF1 SimpleStrategy,
  durable-writes keyspace and validates CQL peers/schema. Then **every storage
  host must pass `probe --cluster`**, requiring its nodetool ring to contain
  exactly the five requested `UN` nodes, and comparing effective YAML with the
  running `system_views.settings` commitlog policy and persistent data paths.
  Actual racks, tokens and distinct CQL host IDs are checked, not just advertised.
  Coordinator-only CQL proof uses scope
  `cluster_metadata_requires_all_storage_cluster_receipts`, not full ring/ack
  admission. `commitlog_sync=batch`, not periodic, is
  required: the pinned
  [5.0.9 configuration](https://github.com/apache/cassandra/blob/cassandra-5.0.9/conf/cassandra.yaml)
  specifies that batch/group wait for commitlog flush before acknowledgement.
  [SettingsTable](https://github.com/apache/cassandra/blob/cassandra-5.0.9/src/java/org/apache/cassandra/db/virtual/SettingsTable.java)
  reads the running raw configuration. JMX is local with node-index-specific
  ports 7199–7203 for loopback qualification, not a remotely exposed admin API.
* **FoundationDB 7.3.77:** five storage-class processes with distinct machine/zone
  IDs and one transaction-class coordinator process, all explicitly addressed.
  Coordinator initialization uses `configure new single ssd logs=1
  commit_proxies=1 grv_proxies=1 resolvers=1`, as supported by the
  [7.3.77 configuration parser](https://github.com/apple/foundationdb/blob/7.3.77/fdbclient/ManagementAPI.actor.cpp).
  Storage roles are recruited by FDB, not invented from `--class`: live
  `status json` must show availability, full replication, single/RF1, all six
  correct version/address/locality identities, actual storage roles on **all
  five storage hosts**, plus actual log/proxy/resolver/master/controller roles.
  Full status is freshly fetched on **each of the six node probes** and retained,
  including placement and statistics; five empty processes without recruited
  storage roles fail admission. `prepare` and every `start` create the admitted
  `/data/logs` directory: the pinned server opens trace files but does not create
  its `--logdir`. Process-reported trace/file creation errors fail admission.

For actual local protocol qualification, set `qualification_only: true`, use six
distinct loopback IPs (for example `127.0.0.20` through `.25`) and unique
pseudo-machine IDs, and optionally use
`/tmp/tidehunter-kv-comparison/<run_id>` as data root. Execute every node-index
command on the same Linux Docker host. This bypasses physical NVMe admission;
all actual database/topology/replication/ack checks remain. TiKV additionally
uses an explicitly nonphysical 8 GiB store-capacity limit and PD's supported
`region-score-formula-version="v1"` **only in qualification**. The default v2
score has a 50 GiB absolute low-space term
([pinned implementation](https://github.com/tikv/pd/blob/v8.5.4/pkg/core/store.go));
on an 8 GiB loopback fixture tiny free-byte differences otherwise evacuate an
entire owner after scatter. Physical plans keep v2 and do not set a capacity
override. Actual schedule configuration is retained and admitted.
FoundationDB qualification explicitly passes
`--knob-min_available_space_ratio 0.01` to all six servers. **Physical plans pass
no knob override and retain the pinned 0.05 default.** The absolute 100,000,000
byte minimum and 0.01 safety-buffer ratio are not overridden
([7.3.77 ServerKnobs](https://github.com/apple/foundationdb/blob/7.3.77/fdbclient/ServerKnobs.cpp)).
This is only for a finite tiny functional fixture on a shared host, not a
relaxed cloud admission policy. The actual local diagnosis found approximately
3.6–3.9% free space on the shared filesystem: Ratekeeper trace events reported
`TPSLimit=0`, `Reason=7`, which the
[pinned Ratekeeper source](https://github.com/apple/foundationdb/blob/7.3.77/fdbserver/Ratekeeper.actor.cpp)
names `storage_server_min_free_space_ratio`. That blocked ordinary transactions
and later global status queries; increasing status timeouts would not fix it.
The observed coordinator cgroup had zero CPU-throttled periods, so the declared
CPU split remains unchanged. Each FDB proof now records the inspected actual
server argv and local `statvfs` total/available bytes and ratio, alongside the
declared ratio/default-source basis. Unexpected argv/knob changes fail admission.
Plans/receipts mark qualification/nonphysical explicitly. These results cannot
establish EC2/network latency, independent-NVMe scaling or cloud performance.

Actual local control-plane qualification completed two fresh five-TiKV/one-PD
bootstraps separated by guarded data reset: each coordinator proof reported
24 healthy RF1 regions with leaders/peers on all five stores; the first also
retained all six node-local probes. An attempted reset while those containers
existed was rejected. Owned exports, reset receipts and the second bootstrap
proof are under ignored
`checkpoint-work/kv-comparison/qual-placement-durable-b0414d3b/`; final cleanup
reported no errors and stopped every created container. These are actual
topology/persistence-policy checks, not workload throughput or durability
fault-injection results. Actual FDB qualification under
`checkpoint-work/kv-comparison/qual-fdb-fixed-ce6803a29d/` retained six freshly
fetched full-status receipts with all five recruited storage roles, the actual
qualification knob argv and approximately 3.6% available filesystem space.
A subsequent fresh coordinator status was available and healthy. Its bounded
256-byte Rust mixed-workload case completed 208 offered phase operations with
zero errors or unknown mutations. These are functional observations, not
cloud-performance results; the raw workload artifacts must be consulted rather
than treating deployment readiness as proof that every workload passed.
Focused offline regressions remain for the integrating agent to run:
`python3 -m unittest discover -s experiments/kv-comparison -p 'test_cloud_layout.py'`.


## Campaigns, repeat identity and raw exports

```sh
# Default: 7 backends × 3 profiles × 3 offered rates × 1 repeat = 63 finite cells.
python3 experiments/kv-comparison/campaign.py --manifest experiments/kv-comparison/campaign.json \
  --binary target/release/kv-research --output /tmp/kv-campaign-new
# Exactly one backend, retaining the same declared seed/profile/rate/repeat definitions:
python3 experiments/kv-comparison/campaign.py --manifest experiments/kv-comparison/campaign.json \
  --binary target/release/kv-research --backends cassandra --output /tmp/kv-cassandra-rerun-new
# Explicit local subset: comma-separated backend IDs; unsupported, empty, or
# duplicate selections fail before deployment/resource acquisition.
python3 experiments/kv-comparison/campaign.py --manifest experiments/kv-comparison/campaign.json \
  --backends native,tikv --binary target/release/kv-research --output /tmp/kv-selected-new
# API qualification also accepts an explicit backend subset:
python3 experiments/kv-comparison/campaign.py --manifest experiments/kv-comparison/ci.json \
  --backends native,tikv --binary target/debug/kv-research --qualification --output /tmp/kv-api-selected-new
# Emergency/repeated exact-owned cleanup from an explicit campaign result root:
python3 experiments/kv-comparison/cleanup.py --root /tmp/kv-campaign-new
```
An explicit `--backends` subset must be admitted by the selected tracked or
custom manifest; the option cannot add an ID the manifest does not name.
This local runner handles native TideHunter and the other stores. The `hybrid`
ID runs the leased hybrid engine on the rootless ordinary-file fixture, which a
Linux `test-utils` build admits: the coordinator and one owner process use
trusted loopback TCP with ordinary-file targets, and no kernel target or RDMA
hardware is involved. A qualification cell also sets the fixture's coordinator
`index` geometry to the native small values (1 MiB fragment, 4 MiB WAL): the
production default pre-faults three 1 GiB writer-window fragments of the
coordinator's index WAL at open (3 GiB resident for zero operations, measured
2026-11-23), while the native-scale geometry maps 3 MiB. The ID is an API
qualification cell only: the fixture is a loopback route with no independent
device, so `campaign.py` refuses a non-qualification hybrid cell and timing
belongs to `local_dry_run.py`. For kernel routes or several owners, use
`local_dry_run.py` with a leased NVMe-oF case or the kernel qualification in
`local_dry_run_targets.py`.


### Valkey TCP and matched RDMA controls

`valkey_tcp` is a real five-primary Valkey Cluster comparator in `distributed`
layouts, not a standalone server relabeled distributed. The maintained
redis-rs 1.8.0 client caches the cluster slot map and handles MOVED/ASK responses.
One MGET uses its native cross-slot split/ordered reassembly, including duplicate
and missing keys. No adapter-wide mutex serializes operations. The Rust feature
is `valkey-tcp`; `put_batch` is unsupported, not emulated with separate SETs.

The digest-pinned image is
`valkey/valkey:9.0.7@sha256:7e1deda01b64ece3167d370ab5be3452d29734feec22cbcbc69b3a64f6859d6d`.
Admission records actual server/configuration/persistence evidence and requires
RF1, no replicas, five connected primaries and unique coverage of all 16,384
slots. Lifecycle readiness compares every primary's slot view and cluster links.
Only private, isolated, unauthenticated TCP endpoints are supported.

```sh
# Standalone real-API qualification; helper owns startup/export/cleanup:
python3 experiments/kv-comparison/campaign.py \
  --manifest experiments/kv-comparison/ci.json --backend valkey_tcp \
  --binary target/release/kv-research --qualification --output /tmp/kv-valkey-api-new
# The normal campaign.json distributed layout uses all five primaries:
python3 experiments/kv-comparison/campaign.py \
  --manifest experiments/kv-comparison/campaign.json --backend valkey_tcp \
  --binary target/release/kv-research --output /tmp/kv-valkey-distributed-new
```

GET reads the in-memory Valkey database; AOF is not a cold-read/NVMe tier.
Writes use AOF `appendfsync=always`, including during rewrite; normal maintenance
is not disabled. A memory-capacity failure under `noeviction` is a real failure,
not a reason to silently evict or change persistence. Do not claim equivalent
durability/security to other cohorts from common API shapes alone.

[`../valkey-infiniband`](../valkey-infiniband/README.md) provides independent
InfiniBand-only qualification; it does not qualify Falcon or other generic RC
fabrics. `prepare_valkey_rdma.py --output <new-directory>` builds the pinned
upstream server and CLI with `BUILD_RDMA=yes USE_SYSTEMD=no`, then separately
rebuilds bundled libvalkey with `USE_RDMA=1 static`. The services use systemd's
`exec` protocol, not optional `sd_notify` integration. Pass that checkout as `--valkey-source` to
both `cloud_package.py build` and `stage` to include the optional Rust feature
and the same source-built server and CLI in the sealed runtime. The build needs
RDMA-CM and verbs development libraries; execution also needs the compatible
runtime libraries, provider, devices and an actual qualified RC fabric.
Neither packaging nor a provider name proves GCP Falcon compatibility.

`qualify_valkey_tcp.py` starts five owned, packaged Valkey primaries on local
loopback addresses, initializes and admits the real cluster, and runs the paired
libvalkey TCP adapter's functional qualification and short workload. Its
`--standalone` option runs one primary instead. This is local TCP functionality
evidence, not an RDMA fabric qualification or a performance comparison.

With `fleet.valkey_rdma_package=true`, the cloud lifecycle uses the packaged
server for both Valkey arms, a separate owned systemd service per primary and
five explicit `rdma_address` values. The paired TCP arm uses the same libvalkey
client pool as RDMA; ordinary TCP-only campaigns retain their existing image and
client. Cluster initialization and bus traffic use control TCP; RDMA admission
uses the RDMA listener for configuration, topology and functional SET/GET/DEL.
EFA is not a substitute and there is no TCP fallback. Package admission and
software tests do not establish compatibility with any specific NIC: a real
five-primary preflight on the target fabric is required before measurement.

The local `valkey_rdma` selection requires `VALKEY_RDMA_RUNTIME` to point to
the sealed package's `runtime` directory and `VALKEY_RDMA_ADDRESS` to a
non-loopback IPv4 address already configured on the intended RDMA fabric.
It starts one primary for qualification or five local primaries on distinct
RDMA ports for the distributed layout, using owned systemd services. These
share one host and storage; they do not establish multi-host performance.
RDMA PING and per-primary SET/GET/DEL must succeed before workload execution.
When a local campaign selects both Valkey backends, its TCP arm uses the same
packaged server and bounded libvalkey client as the RDMA arm. A TCP-only
campaign retains the existing Docker image and redis-rs client.
Both the local and cloud paths require an actual RC-capable device and system
RDMA-CM/verbs libraries; EFA and loopback TCP are not substitutes.


The default primary matrix includes native TideHunter, TiKV, Cassandra,
FoundationDB, Valkey Cluster TCP, Garnet and Apache Kvrocks. Development manifests
use one independent repetition. Optional embedded controls stay in a **separate**
copied manifest and output directory: set `backends` to `["native","rocksdb","blobdb"]`
and `max_runs` to 27 for the same three-profile/three-rate/one-repeat design. Their
one-process API boundaries and acknowledgement policies are an embedded control
tier, never a pretend distributed deployment.

To reuse a separately started exact-owned stack, add `--reuse-state /tmp/kv-tikv`
and `--backend tikv`, with the manifest's same `distributed` layout. Every cell
still has a new isolated key namespace, but receipts explicitly label underlying
storage **reused/nonfresh**, regardless of the profile's logical aging label.
Reused data/background state is not pooled with fresh deployments. The harness
exports/rechecks the existing stack and deliberately leaves it running, including
on workload failure; terminate it with `local.py stop --state /tmp/kv-tikv`.
CI does not use reuse mode.

The campaign manifest is admitted before expansion: explicit supported backends,
unique profiles/rates, finite positive/reasonable integer bounds, repeats and
`max_runs`. `order.json` is the complete seed-randomized order; a backend rerun
filters that order, not an independently picked convenient order. Each cell uses
a fresh database, generated namespace, effective config and dataset seed; fresh
and aged identities cannot accidentally share data. All cells are sequential.
`base_config` reuses the common Rust example schema. Edit it/a copied base config
for 256 B/1 KiB/8 KiB values, mix, entropy, distribution, operation counts and
admission limits; workload and byte/deadline limits must remain matched. For more
value/mix/distribution cells use separately named manifests, not implicit mutation.
Aging is the declared finite overwrite/delete phase, not a duration-based
unbounded warm-up. Open-loop offered rate is independent of completion; report
rejections, unknown outcomes, timeouts and achieved throughput, not just successes.

`--qualification` explicitly disables preload/warm-up/aging/measurement, uses a
90-second run deadline, 10-second shutdown grace and 5-second request timeouts,
while retaining the real deterministic API qualification and final checks. Its
effective JSON and logs are retained; zero timed workload samples are expected
and deliberately rejected by performance analysis.

The supervising Python process starts a new owned process group, imposes a wall
limit independent of Tokio/native blocking calls, preserves logs/live output,
and terminates/reaps the exact child group on deadline/failure. Termination does
not roll back mutations. Server containers have separate hard cgroups. The receipt
records client/hardware/OS/affinity/block devices, source revision, binary/config
hashes (binary SHA256 **and** Blake2b-512), exact timestamps and failures.
Before any DB starts, Rust's JSON `--validate-config` output is retained in
`admission.log` and its actual serde `admitted_config` in `normalized-config.json`.
The supervised runner consumes that normalized file; the controller requires
Rust `manifest.run.config` to match it and `manifest.run.binary.blake2b512` to match
the admitted executable. The original requested `config.json` is also retained.
After runner exit, `receipt.artifacts_sha256` binds the exact final
`manifest.json`, `summary.json`, `samples.csv` and `metrics.prom` bytes before
success is accepted.
`source.zip` contains tracked source bytes
and new source/configuration under the explicitly enumerated framework paths,
including observability, with per-file SHA256. Ignored untracked files, `.state`, runtime
artifacts, secrets/credentials directories, symlinks and unrelated user-untracked
files are excluded. Source revision alone is not a dirty-tree identity. Server
export includes image IDs, actual hard cgroup limits, versions, topology and bounded logs.
Actual server command/entrypoint/environment are bound by a normalized SHA256
without exporting environment values; only generated hostname/cluster identities
are masked. Cache/heap changes therefore split cohorts. Mounted TiKV/PD config
bytes are also part of the admission boundary. Rust retains `manifest.json`,
`summary.json`, all bounded `samples.csv` rows, `live.prom` and `metrics.prom`.
Keep **entire** campaign directories, not screenshots or isolated summary numbers.
Resource caps are not cloud pricing, and no local estimate is cloud billing.

## Strict offline analysis

```sh
python3 experiments/kv-comparison/analyze.py /tmp/kv-campaign-new/0000-BACKEND-PROFILE-rRATE-n0 \
  /tmp/kv-campaign-new/OTHER_MATCHED_REPEAT --output /tmp/kv-pooled.json
```

Pass **only matched completed performance repeats**. Qualification/failed runs,
zero measurement samples, missing effective BackendInfo and different workload,
seed, phases, limits, versions, binary, hardware, budgets, acknowledgement,
consistency, RF, measurement/group/atomicity strategy or effective configuration
are rejected. The analyzer is intentionally conservative: analyze each backend
and contract separately; unlike-contract backend tables may be shown side by side
with their guarantees, but never pooled into a speedup or common percentile.
Dynamic effective configuration changes can require separate reports rather than
stripping inconvenient fields. Quantiles are nearest-rank over pooled raw samples,
**never an average of per-run p99**. Every operation/outcome remains separate;
rejected/timeout/unknown outcomes remain in the offered-call denominator. Missing
latencies are unavailable, not zero. Conditional successful latency alone is not
an overall response-tail claim; evaluate drop/timeout fraction together with tail.
No shared local timing proves linearizability, crash recovery or replicated HA.

### Research tables and uncertainty

Keep failures and qualification-only runs in the coverage report:

```sh
python3 experiments/kv-comparison/research_report.py /ABS/CAMPAIGN_A /ABS/CAMPAIGN_B \
  --output /tmp/kv-research-report-new
```

This writes `comparison.json`, `comparison.csv` and `comparison.md`. It groups
only identical contracts, retains failed/invalid cells, separates embedded
references from distributed application APIs and refuses copied run identities.
Different durability/RF/consistency/resource budgets remain separate rows, not
automatic speedups. Raw per-operation/outcome samples supply pooled quantiles.
Run-level bootstrap intervals require at least five independent repetitions;
conditional tails also require enough tail observations in **each** run.
A missing interval does not mean zero uncertainty.

For a **predeclared** open-loop response-p99 objective, add, for example,
`--p99-slo-us 1000 --minimum-success-fraction 0.999 --slo-operation read`.
The JSON retains every observed offered-rate point and rejects overloaded,
slow or undersampled points from the observed admissible maximum. It never
claims that a finite local rate sweep proves sustainable capacity, future-tail
bounds, HA, cold-device latency or competitiveness on an independent-NVMe cluster.
No objective is silently chosen when these options are absent.
`--allow-incomplete` permits exporting failure coverage with exit success; it
does not turn those cells into performance results.

## Monitoring interface

Monitoring remains independent; databases never start with monitoring implicitly.
The explicit integration is:

```sh
python3 experiments/kv-comparison/observability/stack.py configure --results /ABS/CURRENT/result
python3 experiments/kv-comparison/observability/stack.py start
# Or campaign.py ... --observe explicitly configures AND refreshes/starts monitoring before each cell.
python3 experiments/kv-comparison/observability/stack.py status
python3 experiments/kv-comparison/observability/stack.py stop
```

`--observe` refreshes the exact-owned observer mount before workload timing and
leaves monitoring running until explicit `stack.py stop`. Requested mode and the
actual known observer project's presence, image/resource identity and health are
captured before and after every run. Omitting `--observe` **does not prove that
monitoring is off**: an externally started known project is recorded as present;
Docker/inventory failure is unknown, and absence only attests that exact project,
not arbitrary host observers. The harness never stops a user's observer implicitly.
Different observation contracts are not pooled. Aggregate process RSS can
double-count shared resident pages; it is a conservative sampled admission bound,
not independently attributable physical RAM or device I/O.

Prometheus 127.0.0.1:9090, Grafana 127.0.0.1:3000, explicit-current exporter
127.0.0.1:9899 and node exporter 127.0.0.1:9100 are loopback-only. See
[observability instructions](observability/README.md) for credential/provisioning,
freshness and exact-owned cleanup. Dashboards are observation aids; raw sample
and source/config/deployment artifacts remain the evidence.

## CI boundary and primary design anchors

**Harness launch rule.** Before launching any comparison benchmark (local `campaign.py`/`local.py`, GCP, AWS, or direct `kv-research` comparison run), require a green run of `.github/workflows/kv-comparison.yaml` on the exact package revision (the commit recorded in the package/source receipt). All four comparison jobs must pass: Local KV adapter qualification, both Adapter feature tests shards, Fresh-lifecycle TiKV CQL FDB and libvalkey TCP replay, and Lint feature-gated backends. The pull-request trigger applies the comparison path filter in its `comparison-paths` gate; a Tidehunter-only PR may therefore skip the comparison jobs unless the `run-comparison` label is applied or the workflow is dispatched. If no matching green run exists, push or tag the package revision and either add `run-comparison` to its PR or dispatch `kv-comparison.yaml` with `workflow_dispatch` on that ref, then verify the run's head SHA equals the package revision before launch. Push and nightly runs on the default branch qualify only the commit they ran on; a scheduled or older run does not substitute for the package revision check. Retain the workflow run URL and head SHA with the benchmark receipts.

`.github/workflows/kv-comparison.yaml` is a cheap credential-free PR/manual/scheduled job:
pinned existing action SHAs, Cargo dependency cache, explicit native dependencies,
`cargo test --locked -p kv-research --features tikv,cassandra,foundationdb,fabric,valkey-tcp`, fixed
job/step deadlines, sequential real native/Tidehunter-TCP/TiKV/Cassandra/FDB/Valkey qualification under
`--observe`, and actual Prometheus/Grafana datasource plus concurrent provisioned
dashboard query verification after each backend (`stack.py verify --output JSON`).
Unconditional cleanup independently attempts both exact-owned database cleanup
and observer stop, preserving failure if either fails; artifacts survive failure.
Only result/provenance/query receipts are uploaded, never observer `.state` or
its generated secret. It has no push/benchmark-branch/paid trigger. The
workflow-dispatch `backends` input accepts a comma-separated supported subset;
blank uses the ordered backend list in tracked `ci.json`. Pull requests use
that same tracked list. Invalid, duplicate, or empty list entries fail before
resource acquisition. A failed requested dependency, server, readiness or
adapter exits nonzero. A tiny single-process test proves only the functions
actually exercised, not distributed latency, replication resilience or
physical ownership scaling.

The local job installs pinned boto3/PyYAML in its own virtual environment for the
offline lifecycle tests; having the SDK installed does not grant AWS credentials.
Local and cloud TiKV launches explicitly allow 1,048,576 open descriptors instead
of inheriting Docker's host-dependent limit. The first PR runner inherited only
65,536 and TiKV rejected startup before workload execution. This follows
[TiKV's deployment prerequisite](https://docs.pingcap.com/tidb-in-kubernetes/dev/deploy-failures/#ulimit-is-not-large-enough);
the harness does not reduce RocksDB's file budget to conceal a startup failure.

Current normal-run validation also requires present values when preload covers
the dataset and no configured operation can delete a key. Missing ordinary reads
or missing members of read-many groups then fail instead of inflating successful
goodput. Delete-capable and unpreloaded workloads retain valid absence semantics.
Historical exports made before this oracle fix remain unchanged; their success
counts alone do not certify that every expected value was present.
Current closed-loop dispatch also replenishes an idle worker rather than placing
a replacement behind a busy worker's private queue. Older concurrent closed-loop
throughput and response times can include that scheduling bias. This does not
explain single-outstanding-request latency or separate Sui checkpoint results.
The open-loop arrival schedule, admission bound and rejection semantics remain
unchanged.
TiKV repetition matching uses the adapter's `tikv_raw` identity. It retains
configured placement/version while excluding volatile store IDs and heartbeat
observations; the original deployment evidence remains unchanged.

Credential-free CI qualification allows 15 minutes for native prerequisite
downloads within an 85-minute job limit. A slow package mirror previously exhausted
the five-minute setup step before compilation. This does not extend the paid
fleet's three-hour lifetime or enable AWS access during qualification.

Plots retain validated partial failures as diagnostics and coverage, never as
successful performance points. Cold-read availability is derived from the current
export, not historical FoundationDB failures. Primary curves require common
completed repeats across all requested systems; the separately labeled cold
cohort explicitly lists excluded systems and still requires matched repeats.

Release preparation probes `rustc` and records `cargo` from the extracted source
directory, just like compilation. This makes its admitted `rust-toolchain.toml`
select Rust 1.90 instead of a hosted runner's unrelated default toolchain.

EFA startup admission follows the Rust endpoint hints, not the transport label:

| Path | Provider | Fabric | Requested capabilities | Requested mode |
| --- | --- | --- | --- | --- |
| Ordinary EFA messages | `efa` | `efa` | `FI_MSG\|FI_DIRECTED_RECV` | `FI_CONTEXT` |
| Direct messages, including EFA-native without resident reads | `efa` | `efa-direct` | `FI_MSG` | `FI_CONTEXT2` |
| Registered-RAM reads | `efa` | `efa-direct` | `FI_MSG\|FI_RMA\|FI_READ\|FI_REMOTE_READ` | `FI_CONTEXT2\|FI_RX_CQ_DATA` |

`fi_info -p` selects a **provider**; `-f` selects a **fabric**. Passing
`efa-direct` to `-p` rejected the first fleet before any measurement.
The [pinned CLI implementation](https://github.com/ofiwg/libfabric/blob/3cc1095272b07ebeb5cc8f44851af6aa3eb75e41/util/info.c),
[provider rules](https://github.com/ofiwg/libfabric/blob/3cc1095272b07ebeb5cc8f44851af6aa3eb75e41/man/fi_efa.7.md)
and [Rust hints](../../tidehunter-fabric/src/endpoint/resources.rs#L540)
define these selectors and masks. The pinned direct-RMA provider requires
hardware read **and write** support to advertise RMA.
[AWS lists both capabilities for all four permitted machine types](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/efa.html#efa-instance-types);
this establishes type eligibility, not actual device or endpoint admission.
Native-read, registration and geometry checks remain mandatory. No TCP fallback
is introduced. Each host retains a source/binary/host-bound
`fabric-admission.json`, including passed observations before a later failure;
discovery alone does not certify endpoint operation or performance.

`campaign-validation.json` reports benchmark validity separately from resource
closure. A startup export without `matrix.json` remains incomplete, with its
original controller error and unknown completed-case count; it does not acquire
invented metrics. `cleanup-validation.json` reports verified resource closure
independently. A successful cleanup is not a successful benchmark; unsafe or
tampered export evidence is still rejected.

Atomic allocation attaches the six distinct instance profiles after launch.
The KV installer now mirrors the retained
[Sui atomic bootstrap's post-profile agent restart](../aws-sharded-wal/atomic_start.py#L285):
after its private bundle download and runtime admission prove profile access,
it restarts the already-running SSM Agent before publishing readiness.
[AWS documents role discovery or agent restart after role attachment](https://repost.aws/knowledge-center/assign-iam-role-ec2-instance).
`ssm-agent-profile-refresh.json` records this process activation, **not** successful
managed-node registration. The controller must still obtain real command
acceptance within its existing bound; neither timeouts nor IAM policies are
relaxed. The real registration path cannot be validated on a non-EC2 laptop.

Design anchors: Tidehunter paper §§3/6 (`../papers/parsed/Tidehunter-2026-v2.md`
relative to the containing project) separates Value-WAL/index publication,
materialized-value reads and fill/measurement phases; native source remains
unchanged. [TiKV config template](https://github.com/tikv/tikv/blob/v8.5.4/etc/config-template.toml)
and [Titan](https://docs.pingcap.com/tidb/stable/titan-overview/) anchor server knobs;
[Cassandra architecture](https://cassandra.apache.org/doc/stable/cassandra/architecture/storage-engine.html)
and [official container entrypoint](https://github.com/docker-library/cassandra/blob/master/5.0/docker-entrypoint.sh)
anchor startup; [FDB container source](https://github.com/apple/foundationdb/blob/7.3.77/packaging/docker/Dockerfile)
and [architecture](https://apple.github.io/foundationdb/architecture.html) anchor
client library paths and coordinated roles. [YCSB](https://doi.org/10.1145/1807128.1807152)
is a workload vocabulary, not an excuse to compare unlike adapters or assume its
pacing corrects coordinated omission. The harness does not copy go-ycsb's older
client dependencies or FoundationDB read-merge-write semantics.

## Source-bound cloud packages

`cloud_package.py` performs **local packaging only**; it never calls AWS or
launches a fleet. The release target is Ubuntu24.04 x86_64, Rust1.90.0, with
`tikv,cassandra,foundationdb,fabric` in one executable. RocksDB is not needed for the
cloud matrix. `fabric` enables the real engine fabric feature, including direct
and device-RMA code; it does not install or qualify EFA hardware.

The protected AWS workflow selects **one** suite through
`../aws-sharded-wal/suite.json` (default `kv-comparison`), with an explicit manual
override for the original `sui-transport` suite. It does not run both campaigns.
Its KV compiler job is credential-free, `contents: read` only, and never checks
out Sui or downloads a checkpoint fixture. The pinned Rust toolchain, locked
Cargo sources, checksum-pinned libfabric 2.6.0 and digest/hash-pinned FDB client
feed the maintained `cloud_package` release build. Its mandatory features include
`tikv,cassandra,foundationdb,valkey-tcp,garnet,kvrocks,fabric,nvmeof,test-utils`.

The protected cloud workflow accepts a `backends` comma-separated
`workflow_dispatch` override. Blank leaves the tracked
`experiments/kv-comparison/cloud-campaign.json` backend list in effect;
push/default runs therefore select eleven backend/transport IDs and 310
one-repetition cases. A nonempty value selects an explicit
supported subset (for example `tidehunter_tcp,tidehunter_efa`); invalid,
duplicate, or empty elements are rejected before cloud resource allocation.
The selected IDs and expanded jobs are frozen into campaign artifacts.


`ci_prepare.py build --engine PATH --output PATH [--deadline 10800 --jobs 2]`
requires the clean exact `GITHUB_SHA` checkout on the trusted protected branch.
It freezes, builds and seals the existing package, then runs that actual release
against native, five-owner loopback Tidehunter TCP, and real local
TiKV/Cassandra/FDB qualification servers. Complete same-binary receipts, raw
result hashes and source identities are required before readiness. These
software API checks are not EFA hardware, throughput or physical-HA evidence.
The existing observability/harness and software-provider tests run before the
release preparation; actual EFA hardware admission remains on the fleet.

`ci_prepare.py package --inputs PATH --output ARCHIVE` transports only
`READY.json`, the sealed `bundle.tar.gz`, and bounded ordinary qualification
evidence. `restore --archive ARCHIVE --sha256 HASH --output PATH` validates the
outer SHA, safe paths, unique bounded regular files and modes before extraction.
It restores the existing runtime under `package/` and checks the frozen source
inventory against the current clean orchestration checkout **before credentials**.
`READY.json` binds `engine_sha=source_commit=GITHUB_SHA`, bundle/source-tree/source
archive/manifest/binary identities and the complete qualification inventory.
No expanded compiler output, database or fixture crosses the job boundary;
runtime executable modes and monitoring source are retained.

The operator consumes
`ci_campaign.py run --config ci-config.json --inputs PREPARED_DIR --output PATH
--budget-file ../aws-sharded-wal/budget.json`; cleanup uses the same config/output/
budget. It reuses the existing protected environment, exact-owned cleanup,
independent watchdog and shared ledger rather than creating another cost
authority. Local workflow dispatch never obtains fleet credentials.

The admitted full matrix can emit 21,520,896 CSV rows across preload, warmup and
measurement. `ci-config.json` sets a separate 32-GiB raw export bound and reserves
the same conservative retained-result allowance for S3; it does not assume a
compression ratio. Monitoring archives retain their own 4-GiB bound. The shared
budget guard still filters unaffordable regional candidates before reserving.
Per-role CPU/RAM limits come from the CI config and remain in deployment receipts;
do not attribute differences from an older campaign to code alone if these limits
or cache/workload contracts differ.

Freeze **after all source changes land**. Every output directory must be new:

```sh
PACK="$PWD/checkpoint-work/kv-comparison/cloud-package"
FDB="$PWD/checkpoint-work/kv-comparison/fdb-client-7.3.77"
FABRIC="$HOME/.cache/tidehunter/libfabric-2.6.0"
mkdir -p "$PACK"
# If absent, prepare the native client using the existing digest-pinned image:
# python3 experiments/kv-comparison/local.py prepare-fdb --prefix "$FDB"
python3 -B experiments/kv-comparison/cloud_package.py snapshot \
  --output "$PACK/snapshot-v1"
python3 -B experiments/kv-comparison/cloud_package.py build \
  --snapshot "$PACK/snapshot-v1" --output "$PACK/build-v1" \
  --fdb-prefix "$FDB" --fabric-prefix "$FABRIC" --timeout 5400
python3 -B experiments/kv-comparison/cloud_package.py stage \
  --snapshot "$PACK/snapshot-v1" --build "$PACK/build-v1" \
  --fdb-prefix "$FDB" --output "$PACK/stage-v1"
python3 -B experiments/kv-comparison/cloud_package.py verify \
  --directory "$PACK/stage-v1"
```

The actual Cargo command uses `--release --frozen --target
x86_64-unknown-linux-gnu -p kv-research --no-default-features --features
tikv,cassandra,foundationdb,fabric,valkey-tcp`, two build jobs, generic `target-cpu=x86-64`,
generic C/C++ flags, and source-path remapping. Inherited Rust native-CPU flags
are discarded. It builds the **extracted frozen bytes**, not the mutable checkout,
and admits the source again after compilation. `--frozen` will fail rather than
update Cargo.lock or download missing dependencies; populate the ordinary local
Cargo cache from the locked workspace beforehand if needed.

### Ubuntu24 container build when the host ABI is newer

The inspected development host had glibc2.39, equal to Ubuntu24's baseline;
that observation does **not** admit an old executable. Every produced executable
and mapped native dependency is examined with `readelf` and `ldd`. A host newer
than glibc2.39 is rejected *before* compilation; individual newer
GLIBC/GLIBCXX/CXXABI/OpenSSL requirements, unknown SONAMEs and absolute rpaths
are also rejected rather than uploaded blindly.

`Dockerfile.cloud-build` supplies a real local Ubuntu24 build environment:
amd64 base manifest
`sha256:a2d43bffc46670d7108bb3c0468c67c5557c4c92e83e1e34cbff1322ad1b94dc`,
signed Ubuntu package snapshot `20251001T000000Z`, and the existing
checksum-pinned AWS EFA1.50.0 installer. Setup commands have finite deadlines.
It does not fetch a Rust toolchain or floating libfabric. Mount the existing
Rust1.90.0 toolchain and Cargo registry cache read-only, then perform the actual
release build without networking:

```sh
# Use this INSTEAD OF the host "build" command above, before staging.
# PACK/FDB variables and snapshot-v1 are from the previous block.
timeout --kill-after=30 2400 docker build --platform linux/amd64 \
  -f experiments/kv-comparison/Dockerfile.cloud-build \
  -t tidehunter-kv-cloud-builder:local experiments/kv-comparison
BUILDER="$(docker image inspect tidehunter-kv-cloud-builder:local --format '{{.Id}}')"
RUSTC="$(rustup which --toolchain 1.90 rustc)"
RUST_TOOLCHAIN="$(dirname "$(dirname "$RUSTC")")"
timeout --kill-after=30 5700 docker run --rm --platform linux/amd64 \
  --network none --cpus 2 --memory 8g --pids-limit 1024 \
  --user "$(id -u):$(id -g)" --tmpfs /cargo:rw,mode=1777 \
  --mount "type=bind,src=$RUST_TOOLCHAIN,dst=/rust,readonly" \
  --mount "type=bind,src=$HOME/.cargo/registry,dst=/cargo/registry,readonly" \
  --mount "type=bind,src=$PWD/experiments/kv-comparison,dst=/package/experiments/kv-comparison,readonly" \
  --mount "type=bind,src=$PACK,dst=/work" \
  --mount "type=bind,src=$FDB,dst=/fdb,readonly" \
  --env "CLOUD_PACKAGE_BUILDER_IMAGE=$BUILDER" \
  "$BUILDER" --snapshot /work/snapshot-v1 --output /work/build-v1 \
  --fdb-prefix /fdb --fabric-prefix /opt/amazon/efa --timeout 5400
```

The builder image ID and source-bound recipe hash are retained in `build.json`.
The recipe/commands are implementation, **not an observed successful build**:
run them and retain their actual receipts before declaring any artifact ready.
Missing cached crates, Docker availability, installer/setup failures and actual
provider/ABI admission failures remain hard failures, not synthetic readiness.

### Immutable interfaces and deployment admission

All manifests use `schema_version:1`:

* `source.json`: base `revision`, actual `branch`, truthful `dirty`, `sha256`
  (relative source path → SHA256), `tree_sha256` (canonical inventory hash), and
  `snapshot_sha256` (exact deterministic `source.zip` SHA256). Tracked dirty
  files and new comparison-framework files are included. Workspace manifests,
  Cargo.lock, native engine/fabric/examples/support sources and controller
  helpers are required. Unrelated untracked notes, databases/checkpoints,
  compiler caches, keys/credentials and symlinks are excluded. Suspected private
  credential bytes in otherwise permitted source files fail admission.
* `build.json`: frozen source/archive identities, exact feature/CPU/target and
  Cargo command, Rust/Cargo versions, executable SHA256/Blake2b-512, FDB identity,
  build-time libfabric identity, `ldd` mapped library hashes and ELF version
  requirements. The build log is hashed. A receipt is written only after success.
* `manifest.json`: source identities, executable `binary_sha256` and
  `binary_blake2b512`, `features`, `runtime_efa`, fixed relative `paths` and
  `files` (relative path → `{bytes,sha256,blake2b512}`).
* `bundle.json`: caller-admitted outer archive and manifest identities, each
  `{bytes,sha256,blake2b512}`. It is written only after the actual archive passes
  admission and the checkout still matches the frozen source inventory.

The tar contains `source.zip`, `source.json`, extracted `source/`, `build.json`,
`build.log`, `manifest.json`, `runtime/bin/kv-research`,
`runtime/lib/libfdb_c.so`, and `runtime/fdb-client.json`. Binary/native libraries
are **not** in the source ZIP. Source is bounded to256MiB/20,000 files,16MiB per
file; the entire expanded runtime tar is bounded to512MiB. Archives have sorted
ordinary-file members, normalized timestamps/owners and no link/traversal paths.
No database, checkpoint, operator credential or unrelated untracked note is
published. A changed checkout requires a new snapshot **and** rebuild.

Stage the bundle at an immutable directory on each node. Keep fleet/controller
config, bootstrap receipts, result directories and Python bytecode **outside**
that directory. Execute Python helpers with `-B`/`PYTHONDONTWRITEBYTECODE=1`.
The controller receives `repository_root=<stage>/source`,
`binary=<stage>/runtime/bin/kv-research`,
`fdb_library_dir=<stage>/runtime/lib`, and `source_sha256` meaning the exact
`source.zip` SHA256, not merely a git revision.

Before extraction, the operator/bootstrap must admit the outer SHA from the
locally retained `bundle.json` (never derive the trusted hash from the download):

```sh
python3 -B experiments/kv-comparison/cloud_package.py verify \
  --archive "$PACK/stage-v1/bundle.tar.gz" --sha256 "$ADMITTED_BUNDLE_SHA256" \
  --extract-to "$PACK/admitted-v1"
# On the real EFA guest after bootstrap, using its installed Python helper:
python3 -B "$STAGE/source/experiments/kv-comparison/cloud_package.py" verify \
  --directory "$STAGE" --runtime
```

`verify --runtime` verifies actual loader resolution to the staged native FDB
client and `/opt/amazon/efa/lib`, mapped library ABIs, installed fabric version
and the FDB client's own version API. Do not set `LD_PRELOAD`/`LD_AUDIT`.
The getter requires successful `fdb_select_api_version_impl(730,730)` first;
calling it before API selection can crash natively. Both local `fdb_identity`
(build/stage admission) and guest runtime admission use the same isolated Python
child, with explicit ctypes signatures, checked API-selection status, a
null/version check, faulthandler diagnostics and a10-second deadline. They never
initialize/reselect process-global FDB API state in the long-lived parent and
never start FDB networking. The actual returned `client_version` is retained in
the FDB receipt and compared again on the guest, so local admission exercises
native initialization before any fleet launch.
Hardware `fi_info`/endpoint/RMA admission and real workload checks remain the
controller's responsibility: a local software provider is **not** EFA evidence.

The FDB7.3.77/API730 client from the pinned image was inspected directly:
SHA256 `617572467897d0360f76ffc33f24b58090ee691e3273750d2ff334cc71aae3fa`,
Blake2b-512
`00724ddd562fe794722eefb0acd3fb8ccfcd001500a5c8912aa34ba1b0853350a9da34f47268d4bf514285fa21088c809aa8c2fcf965e253f39498b38deee638`.
Its required GLIBC symbols stop at2.17. Its dynamic dependencies are
glibc/pthread/rt/dl/math, liblzma5 and zlib1, **not** dynamic libstdc++ or OpenSSL;
the final executable's separate dependencies still require their own admission.
Package validation checks both native-client hashes rather than trusting only
`client.json` or a library filename.

The pinned bootstrap EFA installer is1.50.0 with SHA256
`fa6dff8593d866866c13cb4640d9059835cd4efa427971f100ab40c97bef2841`.
[AWS's release table](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/efa-changelog.html)
explicitly maps1.50.0 to libfabric2.6.0amzn1.0/rdma-core64.0.
Do **not** update to current1.51.0/libfabric2.7.0amzn2.0: the engine's strict
provider206.0 negotiation has not admitted that newer provider.
The engine's actual checked contract is AWS libfabric2.6.0amzn1.0,
provider206.0: ordinary EFA protocol4, direct-EFA protocol1, with exact progress/
mode/queue/MTU checks in the engine. The locally cached upstream2.6.0 may compile
the matching ABI, but is deliberately **not** packaged as the AWS runtime.
Guests require the pinned AWS provider, `FI_EFA_USE_DEVICE_RDMA=1`, real device
RMA capabilities and no TCP fallback. No successful native/EFA build or
hardware qualification is claimed from packaging source alone.

Focused offline tests for the integrating agent:
`python3 -B -m unittest discover -s experiments/kv-comparison -p test_cloud_package.py`.
The native regression uses the actual SHA-pinned7.3.77 library from
`checkpoint-work/kv-comparison/fdb-client-7.3.77/lib` or `FDB_CLIENT_LIB_DIR`,
including repeated/concurrent admissions and the local identity receipt.
That class explicitly skips if the real dependency is absent; it does not
substitute a mocked version. Child failure/diagnostic containment remains
covered without the native dependency.


## Development repetition policy

Development campaigns use **one independent repetition**, not fewer measurements
within each case. The eleven selected AWS backend/transport variants receive
298 ordinary cases, including five separately labeled native async write references.
The default adds five write diagnostics and twelve read diagnostics, for 315
cases. Both diagnostic limits zero retain 298 cases; write-only diagnostics
retain 303. Three repetitions give 945, 894 and 909 cases, respectively;
`max_cases=1200` admits an explicit publication/reproducibility
setting. Multiple repetitions do not by themselves justify confidence or
significance claims.
The reviewed AWS raw export limit and corresponding result-storage cost
reservation are 33 GiB; the GCP collector allows 34 GiB per compressed result
object and retains its separate 256 GiB aggregate limit. These are admission
bounds, not estimates of actual exported bytes.

The one-repetition default preserves the selected systems, five sizes,
workloads, concurrency and offered-load levels, cache/registered-RAM/cold-storage
cohorts, preload, warm-up, correctness checks and per-case operation/sample counts
unchanged. The 10,800-second hard deadline and 600-second export reserve also stay
unchanged. Every operation retains its raw API, scheduling and response clocks.
Per-case reports retain nearest-rank p50/p95/p99/p99.9, mean, population standard
deviation, maximum, throughput and rejection counts. Means and standard deviations
for all three clocks are computed after the measurement; undispatched rejections
have response timing but no invented API/scheduling timing. Tail sample-count
warnings remain.

### Read-stage diagnostic campaigns

`cloud-campaign.json` sets `diagnostics.read_profile_limit=256` and retains
`write_profile_limit=256`. The read sampler is global to the database's selected
remote flights; for RPC append profiles the write cap is per append-owning
connection. For live NVMe, a nonzero write limit instead enables a full
measurement-phase client I/O counter window; it does not cap the I/O population.
Neither setting changes measurement operations in ordinary cases. NVMe I/O
frames are not necessarily logical writes. Clock sums have separate sample
counts, overlap, and do not isolate wire, device or CPU time; see
`experiments/nvmeof/LIVE_WAL.md` for the underlying path.

Write diagnostics include a non-destructive coordinator counter snapshot after
measurement and before the completion gate, when supported. The profile remains
armed until the existing post-gate finalization; its separate coordinator
interval may include gate-time background work. Missing snapshots are explicitly
unavailable. Snapshot `available` records collection success, not measurement
qualification: an explicitly undrained phase remains unqualified even if partial
counters were collected. A later connection-profile finalization error does not
invalidate an independently collected, drained coordinator snapshot.
Completion-charged checkpoint counters can straddle the measurement boundary.
The aggregate write-completion wait has no per-call denominator or
request join; mixed connection, storage and checkpoint populations overlap and
cannot explain an individual API p99 by addition or subtraction. The report
shows observed transport security and acknowledgement for diagnostic cases;
compare TCP and verbs only with matching security, acknowledgement and workload.
When present, sampled checkpoint-control wait runs from submission to response
retirement and includes server/flusher wait; its denominator is completed sampled
controls including errors, not completed application writes. Admission stalls
count failed control output-admission polls, and append completions count replies
delivered while sampled control is pending. The per-connection control sample
cap and explicit availability must be observed; absent counters are not zeros.
The sampled run is perturbative: reaching the per-connection append sample cap
can block further append submission while in-flight appends drain and any pending
checkpoint control finishes, before the synchronous profile-stop RPC. This
preserves the bounded sample and control ordering but can add write/checkpoint
interference to the diagnostic run. Profiling disabled (limit zero) does not
introduce that gate; profiled API latencies are not primary comparison latencies.

Read diagnostic twins cover the four distributed transports' 1 KiB scalar and
8 KiB x 32 batch reads, their 8 KiB coordinator/owner cache controls, and the
8 KiB registered-memory cohort for EFA-native. All copied effective cache,
registration, source workload, warmup and read-count settings remain intact;
`diagnostic_source_cohort` identifies the original population. New read twins
are appended after existing jobs to preserve existing IDs and namespace inputs.
Native keeps its ordinary controls and write diagnostics, not a falsely
equivalent owner-read timer.

The additional `resident_first_stage_diagnostics` cohorts cover 256 B, 1 KiB,
8 KiB and 64 KiB scalar reads plus 8 KiB batch32 for every distributed
transport, with both explicit value caches zero. They preserve the source
workload/counts and enable the bounded owner NOWAIT path; 64-KiB members still
exceed its 16-KiB attempt limit and retain async fallback.

The two `registered_ram_fullset_control` cases select EFA-native, all 4,096
keys, C1 and one actual read lane per owner. Their deterministic complete
warm-up is explicit; measurement remains uniform random, with 8,192 scalar
or 2,048 batch32 calls. Source budgets stay 16 MiB/4,096 regions per owner;
the destination remains 20 MiB/640 slots, with 8,192 metadata handles.
`require_device_read=true` prevents software emulation from passing a cloud
hardware claim. The full-set controls do not replace the existing mixed,
first-access or C16 workloads.

`comparison.json`, CSV and Markdown retain observed full-set qualification:
nonzero matching FI_READ posts/completions and no measured message,
grant-acquisition, cache-hit or owner-WAL fallback. Unavailable data is unknown,
not zero. A configured but unqualified control is not described as pure RMA.
The current parser preserves old artifacts without inventing their new counters.
The plotter adds matched async/resident diagnostic figures only when those
cohorts exist in the input. Full-set hardware figures require an explicit
successful no-fallback qualification and `hardware_read_required=true`;
unqualified or software-only observations are omitted with a reason.

To inspect a selected read-diagnostic matrix without launching anything:

```sh
python3 experiments/kv-comparison/cloud_campaign.py plan \
  --backends tidehunter_tcp --write-profile-limit 0 --read-profile-limit 256 \
  --output /tmp/tidehunter-read-diagnostic-plan.json
```

Runtime `diagnostics.read_profile_limit` can be enabled on any supported
distributed scalar, grouped or mixed workload, not only these default twins.
Profiling is off by default in the ordinary Rust example configuration.

`result/read-diagnostics.json` is hash-bound to the receipt and comparison.
A completed requested case without a valid artifact fails admission.
Artifacts are bounded to 256 KiB, including the five-owner boundary snapshots.
The report emits each stage's own count, accumulated nanoseconds, mean and
available maximum; missing observations remain unavailable. It does not
manufacture stage percentiles or an EFA-wire fraction. Original raw API,
scheduling and response distributions are unchanged.

The campaign exporter/Grafana panel exposes terminal read-stage sums, maxima,
counts and availability separately from write stages. These are gauges from
the selected-prefix population, not live rates. See the
[exact timer boundaries and limitations](../../benchmarks/kv-research/ADAPTERS.md#measurement-phase-read-diagnostics).

### Focused read-tier campaign: one fleet, explicit cache policies

`read-tier` is an opt-in mode of the existing AWS workflow/controller, not a
second launcher or fleet. The historical standard matrix remains 297 cases.
The default focused plan contains 258 cases at one independent repetition:
C1 scalar tier controls, relevant C16/four-lane 1-KiB scalar and 8-KiB×32
controls, and native LRU-disabled warm/cold references. All normal per-case
operation/sample counts remain intact; first-access controls measure 8,192
distinct keys rather than reporting a one-request percentile.

Inspect the plan without credentials or EC2:

```bash
python3 experiments/kv-comparison/cloud_campaign.py plan \
  --mode read-tier \
  --backends native,tidehunter_tcp,tidehunter_efa,tidehunter_efa_direct,tidehunter_efa_native \
  --output /tmp/tidehunter-read-tier-matrix.json
```
The following focused-mode counts and registered-owner-cache variants are
historical configurations, not the current branch's generated plan. Use
`cloud_campaign.py plan` with the selected mode/backends for current case counts.

For a shorter one-repetition campaign use `--mode read-tier-focused` (and
`kv_mode=read-tier-focused` in the workflow). With all nine tracked backends it
selects 196 cases with the committed 256-sample write diagnostics enabled; with
`native,tidehunter_tcp,tidehunter_efa_native,valkey_tcp` it selects 111.
Without write diagnostics these counts are 191 and 108 respectively.
Native warm/cold 256-B and 1-KiB controls and each selected transport's
256-B cold-device baseline/profiled pair come first, followed by the existing
primary 1-KiB C16 read/write and 8-KiB batch32 comparison cases for each
selected backend. Each selected native or Tidehunter backend also has a
separate 1-KiB write-stage diagnostic case when configured; headline cases
remain unprofiled. Eight separately named C1 registered controls use 40,960
total client handles (8,192 per owner) before the existing matched tier cases.
The latter include 256-B/8-KiB C1 and 1-KiB scalar/8-KiB batch32 C16 remote,
coordinator, owner, warm-WAL and registered steady/reuse controls where
available. Existing case IDs, keys, operations, and requested settings remain
unchanged; omitted tiers are not inferred. These
counts are plan sizes, not guarantees of completion within the deadline.

The most recent full read-tier run's 256-B registered steady control had
8,146 FI_READ completions and 46 message fallbacks classified as missing
grants (28 on partition 0, 18 on partition 4), despite a full-key warmup.
The 8,192 global handle limit was divided into 1,638 per owner connection;
the two skewed partitions reached that limit. It is not a pure registered-hit
result. The headroom variants are separate cases, not retroactive relabelling.
Coordinator-hit controls likewise require their own observed counters;
configured capacity and a sweep do not prove every access hit.

Read-only, non-cache-dropping snapshots without monitoring selection receive
at most one fresh-key retry within their original all-host timeout. An exact
late receipt can be reconciled; snapshots that drop caches or select monitoring
processes, and other mutations, are never resent after an ambiguous acceptance.
The measurement gate is released only after every host has an admitted result.
The completion snapshot has an overall 110-second budget: up to 60 seconds
for the first attempt and the remaining time for one retry. The engine's
240-second control gates leave room for tracer start/stop and snapshot retries;
the CLI admits finite gates up to 300 seconds. The case deadline is 600 seconds
and the absolute campaign deadline remains three hours, including export reserve.


For a later approved GitHub run on `bench/aws-efa`, select the existing
**AWS EFA benchmark campaign**, `suite=kv-comparison`, `kv_mode=read-tier`,
and the desired backend subset. This documentation does not activate AWS.
The same admitted fleet, cluster placement, source-bound release binary,
hard deadline, export reserve, watchdog and unconditional termination path
cover every tier. Owners/endpoint state are stopped/reset between cases;
changing cache policy does not allocate a second fleet.

The ordered run starts with both explicit value caches and registered-value
grants disabled. It then measures coordinator-only hits, owner-only hits,
registered steady/reuse, promotion-disabled first touch versus grant acquisition,
warm owner WAL, native references, cold-device protocols and a bounded mixed
workload. “Cache disabled” never means Linux page cache, coordinator-index
residency or the provider's transport registrations are disabled. Every case
records requested/effective settings, warm-up/sweep flags, concurrency, lanes,
session observations and its qualification result/reasons.

`data_id` is independent of backend/cache/profile and binds identical key/value
bytes and seed. `source_id` identifies backend, workload, concurrency and lane
populations. Profiled/unprofiled twins use matching input, but remain separate
results; do not pool C1/C16, scalar/batch, first-touch/reuse or cache tiers.
The deterministic unique-key first-touch sweep is not an IID uniform-random
population. Native references retain `value_cache_size=0`; they do not pretend
to be native value-LRU-hit measurements.

Pure coordinator/owner controls have explicit finite-working-set capacity
margins and checked read-memory allowances. The ordinary 512-MiB coordinator
allowance remains the default; larger diagnostic caches require an explicit
allowance and fleet-budget admission. The representative mixed case keeps
1-MiB value caches. A budget that can hold the working set still does not prove
every access hits: strict observed-path qualification decides the claim.

C1 registered controls use one lane per owner. C16 registered controls are
labelled mixed acquisition/reuse until their own interval proves zero messages,
acquisitions and fallback with nonzero matching FI_READ completions. Per-lane
start/end and delta evidence is retained. A session-present flag describes a
locally constructed connection, not a new peer-health check or proof that every
key was warmed on every lane. First-access proof permits unrelated preflight
grants but requires the fresh namespace/sweep and measured issuance population.

The 64-KiB warm-WAL control explicitly says `oversize_async_fallback` because
the resident-first encoded-member cap is 16 KiB. Registered controls do not
claim that 64-KiB values fit their 32-KiB registered-read limit.

Cold-device diagnostics prepare the optional distribution-packaged bpftrace
tool before measurement, with version/hash, kernel/BTF and capability evidence.
Its private bounded maps track kernel request identity; partial completions,
requeues, missing events, errors and incomplete requests remain visible.
Completed driver/block intervals are **not** per-API or NAND-media latency.
The counts-only tracefs fallback cannot prove request matches from sectors and
lengths. Unsupported capability stays unavailable, not zero. Tracer state is
outside the benchmark data mount; failure cleanup stops exact-owned collectors
before another case can start. Native device-traced references are explicitly
labelled: read-profile-off does not mean observer-free.

On failed NVMe cases, before reader teardown the controller retains
`nvme-initiator-failure.json` and its receipt hash alongside the existing client
unit journal and exact-owner failure proofs. After verifying the coordinator's
fleet identity, it captures a bounded case-window kernel journal filtered for
NVMe/RDMA drivers; this is host-wide context, not proof that a message belongs
to the case. For sealed sessions, at most five controllers are selected only
from connected host receipts and rechecked against their sysfs inode, NQN,
transport and address before read-only Identify and error-log requests. Outputs
are bounded to 32 KiB each and 16 error-log entries; omitted controllers,
unsupported tools, identity mismatches and live sessions without sealed host
receipts are explicitly reported as unavailable or omitted, never zero.
Capture failures do not replace the original case failure. Ordinary successful
case sampling is unchanged.

`comparison.json`, Markdown/CSV, diagnostic figures and Prometheus/Grafana
retain tier settings, availability and qualification. Raw API/scheduling/response
samples retain their existing percentile definitions and tail warnings.
Coordinator resolution, remote-flight stages, owner-node boundary samples and
block-request intervals have independent denominators; nested means are not
additive time shares or evidence of pure wire time. See the
[instrumentation contract](../../benchmarks/kv-research/ADAPTERS.md#coordinator-acquisition-and-output-decomposition).

Protocol 14 is required for profiled replies and bounded owner grant telemetry;
rebuild both client and owners before a future hardware run. This local
preparation does not activate AWS. Grant decision deltas use real boundary
queries; source occupancy remains a start/end gauge, and passive lifetime
observations retain their age/generation.


### Single-run figures

The plotter examines **all planned cases**, including failures and `not_run`
entries. An explicitly one-repetition plan can use its single common completed
repetition across the compared cells. Its titles, captions, manifest and CSV say
one independent repetition and no run-to-run variability estimate; it draws no
run-to-run error bars. Within-case latency standard deviation is not a
between-run error bar.

A historical or publication plan with multiple repetitions still requires at
least two shared completed repetitions for a matched multi-run figure. Missing
repetitions do not silently turn that plan into a single-run result. Incompatible
populations remain separate; missing/failed observations are never zero-filled.
Original historical repetitions and their hash-bound artifacts are not changed.

### Selective follow-up decisions

Use existing matched repetitions before buying another run. The retained
variability assessment (archived: tag `archive/multi-design-*`,
`docs/distributed/reports/2026-10-25-kv-comparison-ci-40226403293/variability-summary.json`)
analyzes the two completed histories separately, without pooling their changed
CPU/memory or harness settings. Its
policy (`variability-policy.json` in the same archived directory)
declares these development-triage thresholds before any follow-up measurement:

- API latency: a 10% relative effect and at least a 1 µs absolute effect.
- Achieved throughput: a 10% relative effect.
- Rejection fraction: a one-percentage-point absolute effect.

These are engineering decision thresholds, not statistical confidence or
equivalence bounds. A different question can use different thresholds, but record
the metric, direction and threshold **before** its rerun. Do not change a threshold
after seeing a favorable result.

For each stated comparison, check whether the observed historical spread can
change the material conclusion. If every observed baseline/candidate combination
gives the same conclusion, do not add development repetitions merely to confirm
it, including an unfavorable conclusion. Observed overlap or a small difference
is not a claim of statistical insignificance.

Repeat only report-relevant uncertain or regressed **workload configurations**,
not the full matrix to fill a missing third repetition. A follow-up needs a
reviewed, frozen comparison plan: source/binary identities, server image versions,
hardware/resource budgets, workload/seed and all case settings, guarantee/security
contract, metrics/thresholds, requested repetition count and the **complete set of
backends involved in that comparison**. Run each involved backend under that
plan, not just the preferred backend. Reject a changed-setting comparison as
confounded rather than calling it a reproducible regression. No follow-up is
automatically scheduled by the variability report.

The 253-case unprofiled development matrix is not narrowed by this policy.
Diagnostic cases are additions, not replacements or rows pooled with unprofiled
results. Targeted follow-ups require their own explicit reviewed selection;
publication and reproducibility checks keep multiple independent repetitions.

## Manual source-bound cloud comparison

The manual cloud path is separate from the existing local/CI campaign:

| File | Responsibility |
|---|---|
| `cloud-campaign.json` | One development repetition, five value sizes, eleven backends: 298 ordinary, five write diagnostics and twelve read diagnostics, totaling 315 cases. Three repetitions give 945 cases; the 1200-case admission cap allows them without changing the 10,800-second absolute bound or 600-second export reserve. |
| `cloud_campaign.py` | Identical common profile order per repetition, typed configurations and JSON/CSV/Markdown raw-sample reports. |
| `cloud_package.py` | Dirty-source snapshot, frozen generic-x86 release build, exact hashes and immutable runtime archive. |
| `cloud_bootstrap.py` | Creation-only termination timer before installation, pinned EFA/runtime admission, ready markers and automatic controller startup. |
| `cloud_controller.py` | Guest-side bounded SSM/S3 orchestration, physical admission, case gates, exports and termination in `finally`. It does not allocate EC2. |
| `cloud_layout.py` | Exact-owned node-local preparation, live readiness, export, stop and explicit data reset. |
| `cloud_mcp_budget.py` | Existing conditional-write budget ledger through MCP; no alternate ledger or local AWS credential fallback. |

Allocate one controller/client plus five independent instance-store hosts, in
one AZ and a **cluster** placement group. Operator provisioning, observation and
cleanup use AWS MCP. The guest controller uses scoped instance credentials for
SSM/S3 and exact-fleet termination; the human identity need not have SSM.

Each storage role needs `s3:GetObject` as well as `s3:PutObject` on its **own**
`<run>/results/cells/*/storage/<index>/*` objects. Receipt publication performs
`PutObject` followed by `HeadObject`; AWS authorizes the latter with
[`s3:GetObject`](https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadObject.html).
An uploaded receipt alone does not prove that the SSM command succeeded.
Keep input reads and that node's deployment-capsule reads separately scoped;
do not grant bucket listing, cross-node reads or cross-run access. Before
allocation, simulate the actual role policies **and permissions boundary** for
own-receipt read/write allowance and cross-node/cross-run denial. With multiple
S3 resources, inspect IAM's concrete `ResourceSpecificResults`, not the grouped
`EvalResourceName`/`EvalDecision`.

Exercise a real five-owner local TCP client using the generated cloud options
before sealing a release. `--validate-config` admits the outer typed schema;
it does not open the distributed authority. In particular, the authority's
`max_admitted_batches` limit is **1,000,000**, not 1,048,576. External preparation
rejects values above that engine bound before emitting launch files. Host
startup and stop use bounded five-worker barriers outside measurement; the
client starts only after all five startup proofs, and teardown joins all five
operations before the next case.

Do not launch a bootstrap-only fleet: user data must contain the admitted bundle
and automatic controller capsule before allocation. The exact
`<run>/inputs/controller.json` object is an **activation envelope**, not the raw
controller config. Its pending form has exactly `schema_version=1`,
`state="pending"`, `run_id` and the admitted source ZIP's `source_sha256`.
The ready form has the same header, `state="ready"` and one additional `config`
field containing the existing 14-key raw controller config.

The operator uses AWS MCP for this creation/publication sequence:

1. **Before allocating any EC2**, build `cloud_bootstrap.activation_record(plan)`
   and serialize it to UTF-8 JSON. Precreate the activation object using S3
   `PutObject` with `IfNoneMatch="*"`, `ExpectedBucketOwner`, AES256 SSE and the
   exact serialized body's SHA256 in object metadata/checksum. Verify the full
   downloaded bytes, length, SHA256 and SSE; retain the returned ETag and
   VersionId with that version's verified SHA256. A conditional-write conflict
   is a precondition failure to reconcile, not permission to overwrite a run.
2. Launch only after this pending object and the immutable source/runtime bundle
   are admitted. Bootstrap may read the existing pending state normally while
   the six hosts install. Both envelope states must match the exact plan run
   and source; unknown fields, versions or states fail closed.
3. After **all six guests are ready** and MCP has bound their exact IDs,
   profiles/policies and private addresses, validate the raw physical config
   with `cloud_controller.py validate --config CONFIG.json`. Build
   `cloud_bootstrap.activation_record(plan, config)` and replace pending with
   ready using `PutObject` **`IfMatch=<the admitted pending ETag>`**, the same
   expected owner/SSE, and the ready body's SHA256 metadata/checksum. Verify the
   full ready bytes, SSE, new ETag/VersionId and that version's SHA256. Never
   substitute an unconditional overwrite if the CAS fails.

`cloud_bootstrap.activation_config(plan, value)` returns `None` only for a valid
pending envelope. For ready it validates and returns the raw config, binding its
run/source/binary, account, bucket, region, absolute deadline and package paths to
the admitted plan. Bootstrap unwraps ready into its local raw `controller.json`,
checks the actual coordinator assignment and starts the existing controller.
Local physical-config validation still consumes the raw 14-key config, never an
envelope. There is no legacy raw-S3-config compatibility path.

This gate deliberately requires no `s3:ListBucket` permission. With least-privilege
object-only access, S3 can return **403 AccessDenied for a missing key**, not
`NoSuchKey`; treating that as normal waiting would also hide real authorization
failures. Only explicit valid pending means wait. Missing objects, 403/NoSuchKey,
invalid records and stale bindings are real precondition failures and fail fast.
The existing 900-poll bound and 600-second export reserve still apply; pending
does not extend the absolute lifetime.
The relative guest TTL is fixed by the admitted plan, at most 10,800 seconds;
the immutable absolute deadline may be earlier.
Never recompute TTL as “remaining time minus a margin” while
keeping the old absolute deadline: that can make the guest's pending-time bound
unreachable. The renderer rejects expired or unreachable lifetime contracts
locally, before allocation. Preserve the exact admitted plan/user-data bytes in
the RunInstances request.
Independent watchdog and instance-shutdown guards do not replace final exact-ID verification.

Primary operations are full-value point reads/writes/deletes/misses, concurrent
reads/writes, ordered read-many groups of 32 and an offered-rate sweep. Values
are 64 B, 256 B, 1 KiB, 8 KiB and 64 KiB. Extra cohorts cover Zipf reads,
coordinator/owner caches, trusted native-EFA registered RAM and large-data
OS-cache eviction. EFA, EFA-direct with TLS, and trusted EFA-native without TLS
are separate backends; TCP fallback never counts as EFA. Unsupported cross-store
atomic batches are excluded from the common comparison.

The pre-measurement gate follows completed preload/warm-up. The new completion
gate holds the still-live client after measured calls, before profile finalization,
post-workload qualification, drain and shutdown. The controller captures
`measurement-before.json` and `measurement-end.json` and binds a reproducible
`resource-interval.json` to those original frames. Same-boot/cgroup-inode checks,
host-local monotonic elapsed time and nondecreasing counters are required.
The legacy through-process-exit snapshot remains a separate, broader window.
These windows include driver/oracle/background and gate/control overlap; neither
is pure engine CPU or an API latency decomposition.

Each host's gated frame also records `rdma_diagnostics`, a read-only sysfs
snapshot of device/port `counters` and `hw_counters`, with per-field
availability, device GUID where available, and UTC/monotonic collection times.
At most 128 attributes per host are read, each at most 128 bytes; discovery
limits and truncation are reported. Missing hardware and unreadable or
non-numeric attributes are unavailable, not zero. These are device-wide,
potentially shared counters, not per-QP or per-request evidence; their names
are retained without assuming vendor-specific meanings. Compare only matching
devices and counters from the same boot, allowing for resets and gate overlap.

For TiKV cases only, those host frames include `tikv_diagnostics`: bounded
before/end snapshots of selected raw TiKV Raft, engine, storage, gRPC, thread
and RocksDB metrics, plus PD's replication configuration and actual region/peer
listing on the coordinator. The end frame also requests at most 1,000 Docker
log lines between each host's pre-measurement UTC receipt and its end capture;
a full tail is marked possibly truncated. Each host records UTC and monotonic
start/end times, and the surrounding frame retains boot identity. Snapshots
occur while the measurement gates hold the workload, not during timed calls;
the non-atomic, broader intervals can contain background activity and cannot
attribute a counter or peer to a particular operation. HTTP and logs have finite
timeouts and byte bounds; unavailable observations remain unavailable, never
zero. The client library does not expose per-request retry counts, so that
field is explicitly unavailable. These diagnostics do not retroactively alter
previous campaign artifacts.
Optional OS-cache eviction occurs while the pre-measurement gate holds work.
Engine caches remain: cold-OS is **not** isolated NVMe latency.
Passive owner/RMA samples still retain generation, age, availability and their
lifetime-counter scope. Registered-RAM configuration alone does not prove a hit.

Backends use the same explicit generator namespace and 32-byte logical keys per
campaign/repetition, identical primary order and full per-cell preload. FDB's
reserved-domain encoding adds one physical byte; metadata retains that difference.
This bounds logical dataset
growth. Each external backend block resets between repetitions, only after all
hosts export and stop. External services remain running within a block;
native/Tidehunter cells open fresh engine state. Preload restores logical
values, not identical physical history, compaction or engine-cache state.
These are finite API comparisons, not steady-state or equal-HA claims.

Cloud native primary uses `native_default` geometry and a `value_wal_barrier`
per mutation. `native_async_write` uses the same pure-write workload and geometry
but returns at the native foreground `page_cache` boundary without that barrier;
it is a separate reference, not a durable-primary result. Existing
`native_pagecache` mixed/read controls remain separate. Local performance
campaigns explicitly use `native_default` and retain their existing `page_cache`
acknowledgement; local qualification uses `small` geometry. Native-default
uses production `Config::default()` maintenance and WAL geometry: 128 MiB
fragments, 10 GiB files and 16 maps (a 2 GiB configured mapping window, not
necessarily resident memory). Other named geometries are explicit interventions.
`small` selects only the historical WAL geometry, not the
full historical `Config::small()` maintenance preset; reproducing that old
configuration requires the frozen historical binary. Intermediate `owner_matched`
cases are distinct too. Use fresh paths and do not pool different preset,
geometry or acknowledgement populations. RF1 does not
equalize transaction semantics, FDB's log/storage architecture or encrypted/plaintext
transport. Report these contracts with the figures.
Report admission checks explicit planned native durability and geometry against
the normalized executed configuration; older plans without a geometry field
are not assigned one retroactively.
Plot aggregation also rejects differing observed native base presets across
repetitions of a cell, including known versus missing metadata. Historical
repetitions with all preset metadata missing remain unknown, not verified equal.
CPU/memory caps include control roles; quotas are not dedicated cores. Local
qualification shares one SSD and cannot predict cloud network/disk scaling.

FoundationDB reserves **6 GiB for transaction/control roles and 2 GiB for its
client** within the same 8-GiB coordinator-host allowance; CPU reservations
remain 1 + 3. Plans with less than 8 GiB on that host are rejected. The control
process uses `--memory 4608MiB --cache-memory 512MiB` inside its 6-GiB Docker cap.
The previous 2-GiB control container / 1536-MiB process limit exited with
`ERROR: Out of memory` during the cloud run's 8-GiB preloads. In FoundationDB,
[`memory` is a self-termination limit, not an allocation target](https://apple.github.io/foundationdb/configuration.html#fdbserver-section).
Do not interpret the ensuing client timeouts as cold-read latency or inherent
database ingest speed. Export live server state/logs, not only client deadlines.

The corrected split completed a local **131,072 × 64-KiB preload plus 64 reads**
with zero other outcomes and all six servers still running; all owned fixture
services and data were then removed. Evidence:
`checkpoint-work/kv-comparison/fdbbulk-3eac9a194513/qualification.json`.
This verifies the bounded scenario on one shared SSD, not general FoundationDB
memory sizing or cloud performance. Run `th-7dea3c080cb44d48` retains its original
2-GiB-control / 6-GiB-client figures; this post-run fix has **not** been benchmarked
on AWS. Never rewrite those received results as if they used the corrected split.


Failed/partial cases retain actual offered calls, errors, unknown mutations,
planned-versus-observed coverage and trustworthy raw quantiles. Unvalidated
artifacts never become performance rows. Reports include API/response/scheduling
quantiles, calls/s, logical keys/s and value MiB/s; batch latency is per complete
group, not divided by 32. Tails remain descriptive below their sample thresholds.
Preserve raw rows plus deployment, source, executable, configuration, runtime
and cleanup receipts.

The sole editable budget is `../aws-sharded-wal/budget.json`. Reserve conservative
cost through the existing S3 CAS ledger before allocation; settle usage after
exact-owned cleanup. Do not manually edit generated aggregate reports.
Estimates must identify regional prices, observed instance/volume/IP lifetimes,
storage/retrieval exclusions and billing reconciliation availability.
An estimate is not an AWS final bill.

### Live monitoring and retained offline analysis

The manual cloud controller now starts digest-pinned Prometheus/Grafana and
explicit per-host node/cgroup exporters. The collector is capped and cohosted on
the controller; TSDB writes use its root filesystem, not benchmark NVMe.
Case identity is atomic, and a bounded post-measurement observation barrier
captures even sub-scrape-duration cases without changing workload/API timing.

`results/observability/access.json` records actual private SSM access commands.
The normal retrieved result archive contains
`results/observability/monitoring.tar.gz`, its hash receipt, the original timeline
and completeness/gap evidence. Offline replay starts no database or live scraper
and needs only cached pinned images. Missing telemetry is not backfilled with
current timestamps or zero-valued performance.

See the [monitoring guide](observability/README.md) for commands, exact-versus-live
latency semantics, retention bounds, cleanup and local qualification evidence.
No EC2 run or observer-overhead calibration was performed for this integration.
The historical campaign/report below did not capture these new TSDB artifacts;
its existing host samples and raw results remain the evidence for that run.

## Retained AWS report and offline figures, 25 October 2026

The archived research report (tag `archive/multi-design-*`,
`docs/distributed/reports/2026-10-25-kv-comparison/REPORT.md`)
contains 13 comparison figures in PNG and vector PDF, the full numeric appendix,
an untouched copy of the original CSV, and source/artifact explanations.
The measured fleet is closed. This is synthetic KV evidence, not Sui replay,
isolated NVMe/RDMA latency, equal-HA semantics or a complete 684-case campaign.

With Matplotlib installed in the analysis environment (rendered with 3.11.2):

```bash
python3 experiments/kv-comparison/plot_cloud_comparison.py \
  --input checkpoint-work/kv-comparison/cloud-ops/th-7dea3c080cb44d48/received/comparison.json \
  --output checkpoint-work/kv-comparison/figures-2026-10-25
```

The command performs **offline postprocessing only**. It never launches EC2,
database services or a new benchmark. `figures/plots.json` binds the input hash
and each plotted observation; `plot-data.csv` retains per-repeat values and
observed ranges. Primary comparisons use common completed r0/r1 only; extra
FDB r2 results remain separate in the numeric appendix. Missing/failed points
are never zero-filled and two repetitions do not yield a confidence claim.
The report explicitly records that distributed write profiling was disabled;
API/response/scheduling clocks are not a measured engine-stage breakdown.


## Local diagnostic qualification, 26 October 2026

No AWS operations, cluster launch, commit or push were performed for this change.
The release `kv-research` binary was rebuilt with `tikv,cassandra,foundationdb,efa`.
Native and five-owner TCP each completed one functional run on this shared SSD:

| Backend | Preload rows | Warm-up rows | Measurement rows | Observed stage samples |
|---|---:|---:|---:|---|
| Native | 4096 | 512 | 4096 | 256 scalar mutations |
| Tidehunter TCP | 4096 | 512 | 4096 | 1280 append requests, capped at 256 per owner connection |

Both real completion gates were observed before profile finalization. All measured
calls succeeded; all five TCP owner profiles were captured. The independent
coordinator interval recorded 4096 admitted/completed/durable logical batches.
Append RPCs and logical batches are different counts because groups can coalesce.
Do not treat the owner cap as a global sample limit or divide every component
clock by its owner-sample count.

Actual Prometheus capture/export and fresh offline replay both verified the
original query pages and all 27 executable Grafana panels. Offline replay had
zero live scrape targets. The authenticated browser also verified the labelled
write-stage table; dense, unreadable stat grids were replaced by scoped tables.
All owned local observers and generated database trees were then removed.

Evidence is under
`checkpoint-work/kv-comparison/diagnostic-coverage-20261026T204922Z/`:
`cases/*/local-proof.json`, raw `result/` artifacts, boundary frames,
`monitoring.tar.gz`, online/offline verification and cleanup receipts.
The real kernel-counter probe used an owned **observer-exporter cgroup**, not an
isolated benchmark-client cgroup. Raw client process-group samples remain separate.
This qualifies counter parsing, gate lifetime and rendering, not cloud CPU attribution,
EFA/RDMA performance, independent-NVMe scaling or observer-neutral latency.

Validation: `kv-research` 38 tests passed; Tidehunter 806 passed and 41 ignored
with four harness threads; both packages passed formatting and all-target Clippy
with `-D warnings`. Python suites: 221 comparison tests, 77 observability tests,
and 613 shared AWS-harness tests run with four skips. Pinned Prometheus `promtool`
rate/reset/absence fixtures passed. Two test-only deadline assumptions were fixed:
the five-node fixture has a bounded 30-second liveness guard, and the fenced-reply
test starts its synthetic deadline after fencing setup. Production deadlines did
not change.

Real-artifact qualification also fixed rejection of the full 268-field TCP stage
profile under the former 256-field schema, malformed terminal publication, and
mistaking PromQL `$1` capture replacements for unresolved Grafana variables.
The diagnostic schema remains bounded to 64 KiB and 512 numeric fields; the
16-MiB per-query-page and global archive limits were not raised.

## Local Valkey TCP qualification, 27 October 2026

The digest-pinned Valkey 9.0.7 services and rebuilt redis-rs 1.8.0 adapter were
exercised locally. The five-primary fixture admitted all 16,384 slots, zero
replicas and bidirectional cluster links. All five primaries held actual
benchmark keys after the mixed case. Standalone API qualification also passed,
including full binary values, replacement writes, deletes and ordered MGET
with duplicate and missing keys.

| Five-primary functional case | Value bytes | Measured API calls | Successful raw rows, including preload/warm-up/aging |
|---|---:|---:|---:|
| Mixed read/write/delete/missing-read/MGET | 1024 | 512 | 864 |
| Cross-slot MGET, 32 keys | 8192 | 128 | 416 |
| Cross-slot MGET, 32 keys | 65536 | 128 | 288 |

These are bounded **functional qualification** cases, not a local/cloud
performance ranking or a replacement for the unchanged research per-case
counts. Raw rows retain API, scheduling and response clocks. Prometheus and
authenticated Grafana provisioned-dashboard queries passed for the actual
Valkey results; this was API/query verification, not visual verification.

The node-local deployment interface was also exercised using six logical
loopback roles on this laptop: client-only coordinator plus five primaries,
bootstrap/full-cluster probes, actual Rust API qualification, export, stop and
data reset. All six roles completed cleanup. This does not establish six
physical hosts, independent NVMe devices or cloud performance.

Checks passed: 38 `kv-research` tests; 806 Tidehunter tests with 41 ignored;
comparison/observability/InfiniBand Python suites with 239/77/13 tests; shared
campaign harness with 613 tests and four skips. Native-only CLI and all active
adapter builds passed; all-target Clippy used `-D warnings`. The native-only
binary rejected Valkey without its feature, and the enabled binary rejected
atomic `put_batch` before connecting. The local workflow YAML and ten shell
blocks were syntax-checked, not dispatched.

Compact source/config/image/runtime/timing/monitoring and cleanup receipts are
under `checkpoint-work/kv-comparison/valkey-tcp-20261027T115459Z/`.
Exact-owner checks found no remaining task containers, observer containers or
local database volumes; node-local data directories were reset. Cached images
and pre-existing observer data volumes were not globally pruned.

The separate InfiniBand tool completed offline `plan`; `preflight` correctly
returned missing requirements. No RDMA endpoint, EFA substitution, provider
provisioning, AWS launch, Git push or paid workflow was used.

## Cloud launch preflight, 27 October 2026

Terminal export receipt schema 2 separates the bulk file inventory into
`<run>/results/controller-inventory.json`. The small control receipt contains
its exact run-owned key, length and SHA-256. Both inventory and raw archive
must pass S3 `HeadObject` verification before the launcher accepts export.
Downloaded inventory bytes are checked before any archive extraction; each
extracted file still requires its recorded length and hash. The existing
4-MiB launcher control-JSON bound is unchanged. Bulk JSON uses the existing
32-MiB guest metadata bound; raw file/count/total export bounds remain separate.
The raw archive is uploaded and verified before publishing the bulk inventory.
Inventory publication failure remains a failed export, but cannot prevent the
raw archive upload or exact-fleet termination.

The retained failed-run inventory contains 29,827 files and serializes to
5,320,840 bytes. Local execution of the actual publication/control-reader
functions preserved every entry while reducing the terminal control object
to 767 bytes. This is a local serialization/admission check using in-memory
S3, not a new cloud result or a change to that historical campaign.

The GitHub post-campaign cleanup/retrieval step has a 45-minute timeout rather
than 15 minutes. This permits full-prefix evidence reconciliation after fleet
termination; the EC2 TTL stays 10,800 seconds, its 600-second export reserve
and independent watchdog are unchanged. The editable weekly limit remains
solely in `experiments/aws-sharded-wal/budget.json`; aggregate accounting stays
in the conditional-write S3 ledger.

Both the local GitHub KV qualification workflow and the paid workflow's
credential-free KV preparation job install `matplotlib==3.11.2` before running
the full comparison harness. Renderer tests exercise real headless figures,
including the rule that a single repetition has no run-to-run error bars;
they are not skipped when the library is missing. The exact CI Python pins
were exercised in a fresh isolated Python 3.12 environment before publication.

An additional real five-primary Valkey 9.0.7 preflight passed all slot-view,
RF1/AOF/noeviction checks and mixed workloads at 64 B, 256 B, 1 KiB, 8 KiB and
64 KiB. Each case completed all 376 operations without wrong values, rejected
operations, timeouts or unknown mutations. Ordered duplicate/missing
`get_many` qualification also passed. Both owned clusters and their volumes
were closed. Evidence is under
`checkpoint-work/valkey-readiness-20261027/`; these cases are functional checks,
not substitutes for the unchanged cloud matrix or proof of Valkey RDMA,
Sui integration, cold-storage GET or cross-slot atomic writes.

### Exact-operation SSM recovery

`control_execution.py` guards each guest operation with a run-local durable
started/completed record and a per-operation process lock. Its key, canonical
request and UTC deadline cannot change on replay. A duplicate delivery returns
the completed result without re-running a cache drop, reset or service launch.
A crash or callback error after the started marker remains indeterminate and
fails closed; this is at-most-once execution, not exactly-once liveness.

`Controller.request` first reconciles the exact S3 result after a lost send
acknowledgement. Only a missing object permits at most two replays of the same
guarded command; the shell, response key and original deadline remain identical.
Failed, malformed or foreign receipts cannot become success. SDK blind retries
remain disabled, known invocation failures remain failures, and neither the
work cutoff nor the three-hour fleet expiry is extended.

Control records live under `/var/lib/tidehunter-kv-control/<run>`, outside the
owner NVMe data roots and timed KV APIs. Directory/file sync precedes reuse;
backend data resets do not erase operation identity. The serialized S3 receipt
bound stays 32 MiB; the separate local record bound includes both the bounded
request and result plus their envelope.

Local verification passed all 260 comparison tests. A real threaded guest-entry
fault injection lost the first acknowledgement, delivered the identical command
twice, and observed one filesystem side effect and one completed durable record.
Both guest deliveries returned the same real result. Evidence is
`checkpoint-work/portable-cloud-launch-20261027/control-recovery-proof.json`;
external AWS/identity services were simulated, not the local execution gate.

### Planned backend subsets in figures

Plot selection now reads `planned_backends` from the frozen comparison report,
not from successful cases. Older reports without that field use all their
planned case rows. Only selected systems enter primary comparisons; cache and
native-only figures require the corresponding selected backends. A selected
system's missing or failed case still prevents an unmatched primary comparison;
it is not silently removed or assigned zero.

A Valkey-only 25-case rendering fixture produced ten PNG/PDF figure pairs,
including primary reads/writes, and retained its input unchanged. The figures
use synthetic fixture values, not measured Valkey performance. Single-repetition
labels and the absence of between-run error bars remain unchanged. Evidence is
under `checkpoint-work/portable-cloud-launch-20261027/plot-subset-check-193245Z/`.


## Garnet and Kvrocks industry comparisons

These are actual five-primary TCP deployments, not standalone stores labelled
distributed. `garnet` and `kvrocks` are selectable in local campaigns, the AWS
comparison workflow and the GCP workflow. Each receives the same 25 standard
cases as the other external stores: five value sizes, point mixes, concurrent
reads/writes, MGET32, offered-load sweeps, Zipf reads and the large cold-OS case.
The default AWS plan now has 310 cases and the default standard GCP plan 273.
Existing explicit subsets and historical raw results are not rewritten.

| Store | Pinned image | Observed runtime version |
|---|---|---|
| Garnet | `ghcr.io/microsoft/garnet:2.2.5@sha256:ef84a729cc054b048d8ed17113475890dc6389a8ea8725c34771efe785841137` | `2.2.5` |
| Kvrocks | `apache/kvrocks:2.17.0@sha256:a1e99b3653fb900d5a17b80a9487f74079edc6d5e9b70e3103c01cbfc0d5146a` | `2.17.0` |

Kvrocks's image metadata carries `v2.17.0-rc2`; its pinned source revision
`185d4221df20af8ed3416e4dec4de8917312a2e9` matches the upstream release tag.
The actual executable reported `2.17.0` on every qualified primary. Garnet's
source revision is `8d007138208ce030eb10a50c80e636b1678b83e4`.

Both use the existing redis-rs 1.8.0 async cluster client. Full binary GET, SET,
DEL and missing reads share the existing oracle. Ordered get-many uses native
MGET through the client's cross-slot splitter and response combiner, with one
overall request deadline. Cross-slot atomic PUT-batch is unsupported and rejected,
not emulated by independent SETs.

Garnet enables hybrid-log SSD tiering and a bounded read cache, plus a separate
AOF with commit frequency zero and commit-wait. CONFIG proves the AOF controls;
the live owned image, argv and writable storage receipt prove the tier setting,
which its CONFIG interface does not expose. Recovery fails on recovery errors.
Lookup compaction runs every 300 seconds and checkpoints every 600 seconds.
Kvrocks uses the RocksDB WAL with `write_options.sync=yes`, bounded caches and
memtables, and automatic compaction. These are recorded acknowledgment contracts,
not a claim that every store has identical power-failure or transaction semantics.

Implementation map:

- `benchmarks/kv-research/src/backends/industry.rs`: store-specific admission and
  the shared TCP data path; features `garnet` and `kvrocks` add no Rust dependency.
- `industry_service.py`, `local.py`, `cloud_layout.py`: pinned commands, five-node
  slot bootstrap, exact-owned lifecycle, effective settings and runtime receipts.
- `campaign.py`, `cloud_campaign.py`, `cloud_package.py`, `ci_prepare.py`:
  workload selection, current-source builds, package closure and CI admission.
- `analyze.py`, `research_report.py`, `plot_cloud_comparison.py`: evidence
  validation, separate storage/guarantee labels and figures.
- `observability/campaign_{monitor,exporter}.py`: explicit owner INFO targets,
  pinned engine counters and existing per-process/device metrics. INFO collection
  has a 750-ms aggregate deadline and 150-ms per-response deadline, below the
  two-second host scrape timeout. Missing fields remain unavailable.

Build and exercise the local CI API path:

```bash
cargo build --locked -p kv-research --features garnet,kvrocks,valkey-tcp
python3 experiments/kv-comparison/campaign.py \
  --manifest experiments/kv-comparison/ci.json --backends garnet,kvrocks \
  --binary target/debug/kv-research --qualification \
  --output /tmp/industry-kv-api-new
```

For a five-repetition local publication copy, set `repeats=5` and `max_runs=315`.
The tracked local development manifest uses one repetition and 63 cases; neither
setting changes measurements within a case.

Local evidence is under `checkpoint-work/industry-comparators-20261102/`.
Both five-primary clusters passed API qualification and mixed workloads at
64 B, 256 B, 1 KiB, 8 KiB and 64 KiB, with no wrong values or unknown mutations.
Both survived SIGKILL of all five primaries and recovered all 64 seeded 1-KiB
values before further reads. The integrated campaign and offline reconstruction
also passed for each store. Live INFO capture returned all five requested
sections per owner; Kvrocks HTTP/cgroup exposition passed `promtool check metrics`.
All task-owned database containers, volumes and the temporary collector were
removed after evidence export.

These runs qualify functionality on one shared laptop SSD. They do not establish
cloud performance, cold-device latency, HA, power-loss safety or superiority over
another store. OS cache eviction does not clear engine caches. Compare actual
device I/O, CPU, memory, network bytes, latency tails and maintenance activity;
do not infer RAM/SSD hits from key-existence counters. Real Sui checkpoint replay
still applies only to native and distributed Tidehunter, not these adapters.

Primary sources: [Garnet configuration](https://microsoft.github.io/garnet/docs/getting-started/configuration),
[Garnet cluster](https://microsoft.github.io/garnet/docs/cluster/overview),
[Garnet pinned source](https://github.com/microsoft/garnet/tree/v2.2.5),
[Kvrocks pinned configuration](https://github.com/apache/kvrocks/blob/v2.17.0/kvrocks.conf)
and [Kvrocks cluster](https://kvrocks.apache.org/docs/cluster).

## Valkey RDMA measurements and the RAM/disk comparison

The [official Valkey RDMA guide](https://valkey.io/topics/RDMA/) reports roughly
twice the QPS in its example, but does not give a fully matched durable-storage
experiment. A [published Valkey 8.0.1 test](https://zenn.dev/colincollapsed/articles/f45eb5304bcc98)
uses 512-byte values, 30 clients, eight threads, ten million operations and
ConnectX hardware:

| Observation | TCP | RDMA |
|---|---:|---:|
| GET p50 | 151 µs | 71 µs |
| GET p99 | 287 µs | 103 µs |
| GET throughput | 183,163.59 calls/s | 424,826.91 calls/s |
| SET p50 | 159 µs | 71 µs |
| SET p99 | 295 µs | 127 µs |
| SET throughput | 175,116.02 calls/s | 395,335.03 calls/s |

These are not our results or a transport-only baseline. The published commands
disable AOF and use different random key ranges: one million for RDMA versus one
billion for TCP. Their hit rates and working sets need not match. Its RDMA GET
maximum is also worse than TCP's; lower central latency does not establish lower
latency at every percentile. Do not compare its SET result with our durable
acknowledgments as if persistence were equal.

Valkey's server database is RAM-resident, not an optional cache above its AOF.
[Persistence](https://valkey.io/topics/persistence/) rebuilds that database after
restart; GET does not fetch a missing value from the AOF.
[Client-side caching](https://valkey.io/topics/client-side-caching/) is a separate
feature. Turning off client tracking, setting an eviction policy, or dropping
Linux page cache cannot turn Valkey GET into a disk-backed lookup. Eviction can
remove keys; `noeviction` can reject writes at a memory limit. Neither is a valid
“Valkey cache disabled” storage cohort.

Keep Valkey labeled as a RAM database with the recorded AOF acknowledgment policy.
Compare its reads with a correctly labeled RAM-resident Tidehunter cohort. Use
the disk-backed engines for cold-storage comparisons, and require actual target
block/cache evidence before calling a Tidehunter observation a cold SSD read.

### Correlated diagnostics in the next manual campaign

`diagnostics.valkey_profile_limit` caps retained **owner-pipeline records**, not
API calls; one cross-owner MGET can produce several records. The manual GCP
specification enables a limit of 256 and appends twelve separate diagnostic
cases: TCP and RDMA, 1/8 KiB, concurrent scalar reads/writes and MGET32. The
previous 461 cases, their IDs/namespaces and operation counts remain unchanged;
the new total is 473. These twins use the same pinned libvalkey client on both
transports. Primary Valkey TCP cases retain their existing redis-rs client.

Both GCP client-preparation paths now request `--cq-diagnostics`. The pinned
server and CLI are built before the exact client-only CQ patch; only the
standalone client archive is rebuilt afterward. Source/archives are hashed and
the package admits only that exact pinned patch. A changed upstream source or
an unrelated dirty native checkout is rejected. An offline source clone can use
`prepare_valkey_rdma.py --source PINNED_CHECKOUT --output FRESH_PATH --cq-diagnostics`.

`valkey-timings.json` joins each retained pipeline to its raw measurement caller
ID and records mutex acquisition, blocking-task dispatch, command encoding,
transport plus parsing, reply decoding and return-to-executor delay. RDMA adds
CQ polling and poll-return-to-CQ observations; TCP reports CQ evidence unavailable.
Poll wait includes waiting for a response and scheduling. It is not pure wire
time, and poll-return-to-CQ is not interrupt-to-scheduler latency.

Caller IDs are measurement identities, not dense sampler ordinals. Mixed
read/write diagnostics retain the original IDs and validate every sampled
mutation against its own raw row; unrelated and unprofiled raw calls do not
invalidate a bounded write sample. Foreign IDs, duplicate IDs, non-mutation
joins and invalid integer ranges still fail admission.

Local software-RoCE validation exercised the actual patched client against
Valkey 9.0.7 with `appendonly yes`, `appendfsync always` and `noeviction`: 128
scalar RDMA records, 64 MGET RDMA records and 128 matched TCP records passed
strict provenance/raw-caller admission. Both RDMA cohorts reported real CQ
completions with no missing records or clock failures; TCP correctly had no CQ
measurements. This validates functionality, not Falcon/ConnectX latency or a
cloud performance comparison.

### Separate upstream-style Valkey reproduction

`valkey-public-reproduction.json` and `valkey_reproduction.py` prepare a separate
native `valkey-benchmark` experiment. They do not change the durable comparison,
its case counts, its clients, or its persistence settings.

Both profiles retain 512-byte values, 30 clients, eight threads, pipeline one,
keepalive and ten million requests per selected test (`ping,set,get`):

- `published-as-written` retains the article's different TCP/RDMA random key
  ranges and its default RDB schedule. AOF is disabled, but snapshots are not.
  This reproduces the stated configuration, not a fair transport isolation.
- `matched-ram` sequentially prefills one million keys on a fresh server, uses
  that same range and seed on both transports, and disables both AOF and RDB.
  This is an explicitly non-durable RAM transport control, not a replacement
  for the durable SET comparison.

The pinned version is Valkey 9.0.7, commit
`fe8d406c0b5a64ec897f6455e4de684629883764`, with its own native RDMA benchmark.
The article used Valkey 8.0.1 and an unpinned separate Redis benchmark fork.
Version, CPU, NIC, placement and affinity differences prevent an exact numerical
reproduction claim. LPUSH/LRANGE are outside this KV subset. Native benchmark
histograms are not our per-operation API/scheduling/response observations.

Generate the full TCP/RDMA command plan without starting anything:

```sh
python3 experiments/kv-comparison/valkey_reproduction.py plan \
  --source /path/to/pinned/valkey --profile matched-ram \
  --host 10.20.0.8 --tcp-port 6379 --rdma-port 6380 \
  --output /path/to/fresh/reproduction
```

Each transport requires its own fresh server/database. Both planned servers
enable the same TCP/RDMA listeners; only the client's selected transport differs.
Each prefill and measurement command has a 900-second deadline. The cloud
server receives a bounded systemd lifetime of up to 1,860 seconds, also capped
by the remaining campaign time, and stops immediately after its case.
These process bounds do not replace VM deletion and campaign cleanup.

Selecting `valkey_reproduction_profiles` wires four isolated native controls
through `valkey_cloud.py`: each selected profile runs over TCP and Falcon RDMA
on a fresh standalone dual-listener server. TCP management uses the default NIC;
RDMA measurements use the Falcon NIC. Native `valkey-benchmark`, server and CLI
hashes are bound into the packaged runtime. Effective settings, process identity,
GET hit/miss/error/eviction counters, full native histograms and owned-server
shutdown receipts are retained under `valkey-native/`.

The manual campaign requires all requested native controls as well as every API
case to finish; its terminal result forwards both sets of receipts. These native
histograms remain separate from the research suite's per-operation API,
scheduling and response samples. Native stdout does not provide an exact
per-operation CSV, population standard deviation or exact p99.9; none are
invented. The standalone libvalkey hooks time the Rust adapter, not these native
client histograms: the build prepares native programs before installing those
adapter hooks.

The selected plan includes the API matrix plus four separate native Valkey
controls. Obtain the current case count from the generated plan rather than
using a historical count. SPDK sealed reads use `tidehunter_spdk_rdma`;
live read, write and mixed twins use `tidehunter_spdk_live_rdma`. They cannot
overwrite or pool the Linux NVMe/RDMA series despite the shared runtime
initiator. The live target uses direct-file I/O, not a target page-cache-hit
claim; the sealed protection remains independently read-only.

Run the bounded local TCP-only functional qualification:

```sh
python3 experiments/kv-comparison/valkey_reproduction.py qualify-local \
  --source /path/to/pinned/valkey --tcp-port 17379 \
  --output /path/to/fresh/qualification
```

The executed 2,000-request qualification recorded zero GET hits and 2,000 misses
for `published-as-written`, versus 2,000 hits and zero misses for `matched-ram`.
Both had zero error replies/evictions and both owned servers stopped. This
demonstrates the hit-population confound at qualification scale; it is not the
ten-million-request experiment or physical RDMA performance evidence.
The full plans retain the original ten-million-request counts.
Local binary hashes, effective configuration, native output and termination
receipts are under
`checkpoint-work/valkey-public-reproduction-20261105/qualification-final/`
in the parent workspace.

## Tidehunter durability tier

Every Tidehunter case (`cloud_campaign.TRANSPORTS`) carries `durability_tier`: `native`
(default, the native Tidehunter contract: ack after the WAL page-cache write; matches only
native `page_cache`) or `synchronous` (the stricter option: ack after the covering WAL barrier;
matches native `value_wal_barrier` and Valkey `appendfsync always`). The difference is crash
loss: after an owner kernel crash or power loss, `native` can lose acknowledged batches above
the owner's synced frontier, while `synchronous` loses none; both survive an owner or
coordinator process crash. A job without a tier, and a generated standard matrix whose spec
has no `durability_tier`, plan `native`. Reviewed specs that were generated with the earlier
synchronous default (`REVIEWED_SPEC`, `REVIEWED_CONTRACT_SPEC`, `cloud-campaign.json`,
`cloud-nvmeof-campaign.json`, workflow specs) name `durability_tier: "synchronous"`, so their
matrices are unchanged; focused selections name their tiers per job. Tiers are never mixed in
one comparison; the plots treat the tier as part of a backend's implementation contract, so a
tier change between repeats is rejected.

The controller writes the tier into the prepare input and a fresh `launch_nonce` into each owner
launch file (omitted tier means native). The owner process applies the tier and publishes a
receipt to `<ready_file>.durability.json` (temporary file, fsync, rename, directory fsync) before
the ready file. The receipt names the owner (partition, database, address), its process (pid,
boot id, start time), the nonce and an explicit tier. `tide_start` returns it; the controller
requires partition, nonce and tier to match, copies the five receipts to
`<case>/owner-durability/node-<i>.durability.json` with the same publish rule, and passes them to
the runner as `external_owner_durability_receipts`. After `nvme_owner_restart` each owner returns
its new process's receipt, which must be a later start of the same owner and launch; the copies
are replaced. A missing, foreign or stale receipt fails the case. A shared sealed-dataset owner
set is replaced when the next case plans another tier.

Admission treats a missing executed `durability_tier` as native and never infers it from the plan;
a job that carries a planned tier also needs the manifest's `durability.confirmed_by_backend_receipt`
to equal it. A job record with no tier predates tiers and is native. The plot dataset refuses a
backend that changes tier and exports `durability_tier` in `plot-data.csv` and `plots.json`.


## Tidehunter contract modes (visibility and recovery)

A Tidehunter case may also name `visibility` (`native` default, or `global_prefix`) and
`recovery` (`native` default, or `committed_witness`). `native` is the single-host contract:
a write is visible when its own batch is inserted, with no cross-owner prefix wait, and
recovery replays every CRC-valid owner WAL frame (an uncertain write whose reply was lost is
recovered). `global_prefix` makes a live read see the contiguous published prefix and makes
the acknowledgement wait for it; `committed_witness` stops recovery at the on-device commit
record, so an uncertain write is dropped on reopen. The modes are orthogonal to the
acknowledgement tier and never change the crash-loss set; they are read-visibility and
recovery bounds, not durability settings.

The planner resolves each mode from the job key, then the spec key, else `native`; a generated
standard matrix copies the spec arm to every Tidehunter job. Reviewed focused, M3, perf, q0 and
native-twin specs are exact case sets, so they refuse a non-default spec arm instead of
silently rewriting the reviewed keys; an opt-in arm is a new standard spec (and review), not
an edit to a focused selection. `cloud_campaign.make_run_config` writes both keys into the run
config, the controller writes them into `prepare-input.json` and requires the prepared
`remote.json`/`external-manifest.json` to state the same values, and every run records them in
`manifest.json` (`backend_info.configuration.visibility`/`recovery` and `run.visibility`/
`run.recovery`). An older run without the keys is native. `plot_cloud_comparison.py`
exports `visibility` and `recovery` in `plot-data.csv` and `plots.json` (from the executed
manifest, falling back to `native`), `focused_analysis.py` adds them to its pairing contract
and rows, and `nvmeof_path.py` adds them to its result columns for Tidehunter rows only.

## Compact leased A/B report

For a completed `leased_ab_compact` export and its generated comparison report:

```sh
python3 experiments/kv-comparison/leased_ab.py --export /path/to/export --report /path/to/report --output /path/to/leased-report
```

The report keeps repetitions separate and labels cache and acknowledgement contracts.
Synchronous leased acknowledgement does not wait for owner root adoption.
The generic comparison plot does not support this selection; use this report instead.
