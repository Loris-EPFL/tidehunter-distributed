
# Distributed Tidehunter

Distributed Tidehunter keeps the values of one database on several machines and the index in the
application process. It is a mode of Tidehunter behind the `experimental-distributed` feature. It
does not replace `Db`, and neither the wire format nor the disk formats are stable yet. The code
is in `tidehunter/src/distributed/`.

## Roles

| Role | Runs in | Holds |
|---|---|---|
| Coordinator | The application process | The index (the large table over positions with versions), the control region, the write and read paths |
| Storage owner | `tidehunter-storage-node` | One value WAL, its *log*, on a local disk, exported as NVMe-oF namespaces |

Each value is stored once, on one owner. Control messages go over TCP, with mutual TLS or, on an
isolated network, without it. Values go over NVMe-oF (TCP or RDMA) between the coordinator and
the NVMe target of the owner's kernel; the owner process is not on that path.

One owner host serves several databases, each in its own directory and subsystem. One database
spreads its batches over several owners. A database has at most one writing coordinator at a
time.

## Write path

1. **Choose an owner.** The calling thread draws two owners and takes the one with fewer
   unfinished batches.
2. **Admit.** The write takes its share of the limits on unfinished batches and bytes, in total
   and per owner, so that a slow owner leaves room for the others. If there is none it waits, and
   fails after `admission_timeout` (by default the outcome timeout of a write).
3. **Assign a version.** A version is the *generation*, the number of this coordinator session,
   and a sequence number. It orders all writes of the database. The caller encodes the records,
   each with a CRC-32, and queues the batch for the owner.
4. **Write.** One sender thread per owner packs the queued batches into a *frame* and writes it
   with one NVMe-oF write into an *extent*, a range of the log that the owner reserved for this
   coordinator. The next extent is requested before the current one is full. Concurrent writes
   share a frame without waiting for each other.
5. **Confirm and apply.** A batch is confirmed when its write completes, which places its bytes
   in the page cache of the owner host. The caller inserts its batch into the index in one
   transaction and returns. No sync is part of a write.

Writes of one key may reach the index in any order; the index keeps the one with the highest
version. A tracker thread advances the longest prefix of versions that are all in the index,
which snapshots, relocation and recovery use.

### Waiting for earlier writes

A write returns when its own batch is confirmed; an earlier one may still be in flight, and a
crash of the coordinator then drops the returned write too (the table of guarantees below).
`Db::wait_confirmed_prefix` closes that window where the application needs it: it returns when
every write that had its version before the call is confirmed and in the index. Call it before
recording elsewhere, for example in another database, that the work of those writes is done.

- On a distributed database, after it returns a crash of the coordinator or of a storage process
  drops none of those writes.
- It runs no sync: a power failure on a storage host can still lose them. `flush` covers that.
- It covers one database. A marker written afterwards into a second database can itself be lost,
  but it then names nothing that the first database lacks.
- It does not wait for writes that start during the call, holds no lock and no share of the write
  limits, and adds no work to writes. It takes as long as the slowest earlier write in flight.
- It fails when the database stops, or when an earlier write is not confirmed within the outcome
  timeout.
- Writes of callers that do not call it keep the window above.
- On a single-node database the call returns at once: it waits for nothing and adds no
  guarantee there.

A batch must fit one frame and a frame one WAL fragment. The largest batch is set by the
`batch_limits` of the database, and a batch holds at most 999,999 writes.

Frames follow each other at their exact length, 8-byte aligned. A device writes whole 4 KiB
pages, so a write starts at a page boundary and sends again the bytes already in that page. A
frame is `len | crc | body`; its CRC also covers the database, the partition, the generation and
the offset, so a frame from another log or another place is rejected.

## Read path

The coordinator resolves a key to a position: the version, the index of the record in its batch,
the owner and the offset in its log. A value comes from the value cache of the keyspace, from
the read cache of the coordinator (`read_cache_bytes`, 8 MiB by default), or from one read of
the owner's namespace on an `io_uring` ring of the calling thread.

A read from an owner checks the record CRC, the length against the position and the key, as
single-node does; a read that fails a check fails. A file that is being retired
carries a reader count and a retiring flag, so that a reader and the retirement cannot miss each
other (`tidehunter-sync-core`); a reader whose record was retired resolves the key again.

A multi-key read resolves pages of keys and reads them concurrently. Each key is looked up by
itself, as in single-node `multi_get`, so the call is not a snapshot. Iterators follow the live
index, as in single-node Tidehunter; they are not snapshots either.

## Snapshots and recovery

The control region records for every cell its latest flushed index, and for every owner log
where replay starts and which end the owner reported as synced. A region is stored only after
every version that it can name is synced on its owner: the value log reaches disk before the
index that names it, as in single-node Tidehunter. See
[the snapshot mechanism](snapshot_mechanism.md).

On open, the coordinator loads the region and fences the previous generation on every owner.
Each owner scans its open log from the replay position, keeps whole frames up to the first
missing or invalid one, syncs them and *seals* the log, which closes it for good. It returns the
records without their values, since the index needs only keys and positions. The coordinator
merges the logs by version and applies whole batches above the cut of the region.

Owners can lose different suffixes of their logs. Recovery keeps the batches of the crashed
generation before the first version that no log holds, and records the ends it dropped, so that
a dropped batch never returns. A log that ends before what the stored control region records as
synced makes the open fail. Data synced after that region was stored, also by a flush, is
recorded nowhere else: if a log loses it, which takes more than a crash (a restored disk, for
example), the log is cut there like any unfinished tail.

### An open refused because it would drop confirmed writes

A database that stops itself first writes out the writes it still holds. When it cannot, for
example because an owner restarted and revoked its exports before the coordinator ran again,
writes that were reported as successful can sit above one that never reached its log. Recovery
would drop them although the application did not crash, so the next open is refused:

```
open refused: recovery would drop 4192 batches, versions 60497 to 64688 of generation 1, ...
set accept_lost_writes: {epoch: 1, first: 60497, last: 64688}
```

A refused open drops nothing. It records the loss in the coordinator directory, in
`refused-lost-writes.v1`, and every further open is refused from that record with the same
numbers, **before it fences any server**: a service that restarts it again and again then uses
up no generation. Such an open still connects to every server first, so one that is down gives
a connection error instead.

To **check again** safely, after repairing a server or with a new program, delete that file. The
next open looks at the servers and is refused again if the writes are still missing.

The versions are an upper bound on what was confirmed: the last one was, the first is the
missing write. The last one can be a copy made by relocation, which holds nothing of the
application's. They cover the generation that stopped. If an older generation lost synced data
as well, everything above its end is dropped too, and only the log line `DURABLE CUT RECOVERED`
names those ranges.

Set `accept_lost_writes` only to **give the writes up**: add the line of the error to the
configuration and open once, and the open drops the writes if they are still missing. The loss
is then recorded and later opens are normal. The setting matches that loss only, since a
generation is never used again, so a forgotten line accepts nothing else. Find out first what
the application must redo.

A coordinator that crashed, or was killed, records nothing and is not refused: it drops what is
above the first missing write, as described below.

## Fencing and leases

Every open reserves a new generation that is never used again. An owner refuses requests of a
generation whose log it sealed. Before recovery reads, the fence write-protects and drains the
files that are still open for the previous generation, so that every write the target had
accepted has ended. Sealed files are exported for reading only.

A generation has one holder, the open that fenced it. Two copies of a database directory opened
at the same time reserve the same generation; each owner accepts it from one of them only, and
the other open fails with `this database is open elsewhere, from a copy of its directory`. When
each copy wins some of the owners, both fail, and the next open succeeds with a new generation.

Only a newer open ends a generation. There is no time limit: no lease, no clock on either side.
The coordinator asks each owner about once a second whether it still holds its generation, and
stops the database when an owner answers that it does not. An owner that does not answer is
asked again for as long as it takes.

- A coordinator that is stopped (`SIGSTOP`, a debugger, swapping) and continued goes on without
  loss: time limits on submitted writes count only the time in which the process ran. A write
  that still waits for admission can fail after a pause longer than `admission_timeout`; it was
  not applied. Unlike single-node,
  a read that was in flight across a pause longer than `timeout` can report a timeout. A request
  to an owner that was in flight can time out and is then resumed; with
  `resume_transient_writes: false` that stops the database.
- A storage process that is stopped and continued goes on without loss, but it still fails the
  writes that wait for it longer than the request timeouts (`timeout`,
  `live_nvme.io_timeout_ms`).
- A pause of a whole host or virtual machine, or a network cut, can still stop the database: the
  kernel gives up its NVMe connections after the keep-alive timeout and does not reconnect them.
  Reopen.
- Taking the database over needs its directory, or a copy of it. The owners write-protect the
  old files before they answer the new open, so the old one can confirm no further write. It may
  answer reads from what it has until its next check, about a second after it runs again.

`coordinator_lease_ms` is no longer a setting; a configuration that still names it is refused.

| Failure | Result |
|---|---|
| A control connection breaks, the owner keeps running | Resumed (`resume_transient_writes`, on by default) |
| A read controller is lost | The coordinator connects a new one and reads again |
| A write fails or a write controller is lost | The database stops: a late older page write could erase a confirmed frame. Reopen |
| A newer open takes the database over, or an owner restarts | The database stops. Reopen |

## Relocation

Relocation frees the space of dead values on the owner logs while writes continue. It follows
the WAL-based strategy of single-node Tidehunter, one pass at a time per database. A pass waits
until the batches up to its cut are synced. Then, one stripe of the log at a time, it copies the
live values to new frames, moves each index entry with a compare-and-set on its old position,
waits until the copies are synced, stores a region that names the new positions and lets the
owner delete the old files. A copy keeps the version of the value, so relocation never changes
which write wins.

A file is deleted only below both the start of relocation and the replay start of the stored
region, and only when no reader holds it. A crash at any step leaves the old entries with their
old files or the new entries with synced copies.

A pass frees at most `index.relocation_max_reclaim_pct` percent (5 by default, as single-node)
of each owner's log, oldest files first, and copies what is still live in it. With a pass every
*T* seconds a log settles near its live data plus what is written to it in *T* × 100 / percent
seconds (20 passes at the default), and a pass copies at most that percent of the live data. As
in single-node, the application asks for passes (`start_relocation`): ask often enough for that
size to fit the disk, or raise the percent, which makes each pass copy more.

Every open writes a new log on each owner, in preallocated WAL files of its own. Once a newer
open has fenced a log, its owner gives back the blocks above the log's end by punching holes;
names and lengths stay. What a reopen leaves behind is the data that was written, as on a single
node, which writes on in the same files. This needs a file system that punches holes, such as
ext4 or XFS; on another one the files stay whole. A build without this refuses punched files, so
a database cannot go back to it.

## Guarantees compared with single-node

The goal is the single-node contract.

| Property | Distributed |
|---|---|
| A write returns when its value is in a WAL page cache and in the index, without sync | Same |
| Later reads see a returned write or a newer one; a batch is visible whole | Same |
| The newest write of a key wins | Same |
| State after a crash is a prefix of the write order | Same |
| A flush makes every earlier write survive a power failure | Same |
| Values are checked against their CRC and key on every read | Same |
| What a crash can lose | **Weaker.** Recovery stops at the first missing write and drops the returned writes after it. Single-node has the same kind of window, but only for as long as a write is being copied into its own memory. Here it lasts as long as the slowest write in flight to any owner, so even a crash of the coordinator alone can lose a returned write. A returned flush protects everything before it; a returned `wait_confirmed_prefix` protects it against a crash, without a sync |
| What the failure of an owner can lose | **Weaker.** While the coordinator runs, an owner's failure can leave returned writes above one that cannot be written out. The next open is refused until the configuration accepts that loss |
| An error from a write | **Weaker.** A write that timed out can still be applied |
| Availability | **Weaker.** A failed owner stops the database until it returns; there are no replicas |
| Loss of power on the coordinator host | **Stronger.** Returned writes are on other machines, subject to the crash row |

Failures are assumed to be crashes. A database is lost if the disk of one owner is lost, or the
disk of the coordinator, which holds the index and the identity of the database: the index
cannot be rebuilt from the logs. Every write passes through the coordinator, which therefore
bounds the write bandwidth, and the index bounds the number of keys.

## How long a database can run

A database is meant to stay open for months. What one open can use up:

* 512 PiB of log per owner and 2^49 batches: years at any device speed. Past them writes are
  refused, and a reopen starts new logs.
* With RDMA, the data a coordinator can hold in one owner's current log is what its network
  card's controllers reach: at least the memory regions and queue pairs for the subsystems of
  1024 WAL files each, counted from the oldest file that relocation has not retired. A
  ConnectX-7 card with 3 owners reaches about 8,700 subsystems per owner. A card with few memory
  regions, such as 16,383, reaches 2 with 10 owners: 2 TiB of 1 GiB files.

What a database uses up over its whole life, and cannot get back:

* 262,143 fencing generations, one per open. An open refused before it fenced uses none, and
  after 8 opens that did not serve, each further one waits up to a minute.
* 524,288 location IDs, one per owner and open.

The gauge `open_limit_used_percent` shows the nearest of these; a warning is logged at 90
percent.

## Running it

A storage node takes one configuration file:

```yaml
listen: 10.0.0.2:9000
tls:
  transport:
    kind: tcp          # mutual TLS
  ca: /etc/tidehunter/ca.der
  cert: /etc/tidehunter/node.der
  key: /etc/tidehunter/node.key.der
host:
  root: /var/lib/tidehunter
  live_target_pool:
    address: 10.0.0.2
    transport: tcp     # or `rdma`
    public_port_base: 1
    public_service_base: 4420
    commissioning_port_base: 17
    commissioning_service_base: 4436
```

```bash
cargo build --release -p tidehunter --features experimental-distributed
sudo ./target/release/tidehunter-storage-node node.yaml
```

The three files are DER, not PEM: one certificate each for `ca` and `cert`, and for `key` an
unencrypted PKCS#8 key (`openssl x509 -outform der`, `openssl pkcs8 -topk8 -nocrypt -outform
der`). The coordinator's `tls` files are read the same way.

The node prints `listening on <address>` and stops on SIGTERM or SIGINT, after it has removed
its targets. `root` and every directory above it must belong to root and be writable by root
only.

`limits.max_connections` bounds the control sessions of all databases on the node. A connection
above it is closed, and the node logs that. Without a `limits` section it is 12 per database of
`host.max_databases` (16 by default, so 192), at least 40 and at most 256; a `limits` section
names all of its fields.

For plain TCP on an isolated network, set `kind: tcp-trusted`, leave `ca`, `cert` and `key`
out, and give `host` a `trusted_coordinator_id` of 32 bytes, the identity under which the node
admits its coordinator.

The coordinator opens a database with `tidehunter::distributed::db::Db::open_remote`, given a
`RemoteDatabaseConfig`: the partitions and their WAL geometry, one endpoint per owner, the TLS
files and the NVMe initiator identity (`live_nvme`). All processes must be built from the same
version and use the same transport.

## Requirements and host settings

[Operating distributed Tidehunter](operating-distributed.md) has the host settings, the ports,
what opening costs and what relocation costs in SSD writes.

* Linux and root on every machine. Storage nodes need the `nvmet` module with `nvmet-tcp` or
  `nvmet-rdma` and a mounted configfs; also with RDMA they need `nvmet-tcp` and `nvme-tcp`, since a
  node write-protects its files through an NVMe/TCP connection to itself. Coordinators need
  `nvme-tcp` or `nvme-rdma`: they connect through `/dev/nvme-fabrics` and use the block devices.
* **The storage network must be private.** Values go over NVMe-oF unencrypted and
  unauthenticated, also when the control sessions use mutual TLS: a target admits a host by the
  name it states. On the control sessions every certificate that the client CA signed counts as
  the same client, and any of them can fence or drop a database: use a CA of its own for each
  deployment.
* RDMA needs network cards whose drivers serve both the NVMe/RDMA host and target.
* A storage node's `root` must lie on a normal local file system (ext4, XFS, ...), not on a
  container's overlay file system: nvmet reports 1-byte blocks for a file on overlayfs, and the
  coordinator refuses the namespace (`namespace geometry or access mismatch`).
* Each owner log must be reached over one path: set `nvme_core.multipath=N` on coordinator
  hosts, or keep every other host away from these subsystems, and do not connect to them or
  reset their controllers by hand.
* With NVMe/TCP, load `nvme_tcp` with `wq_unbound=1`. A worker bound to one CPU starves beside
  busy callers; the open of a database warns when the option is off.
* The kernel's file-backed target can fail a buffered read or write that it could only partly
  serve without blocking. The coordinator then repeats the range one 4 KiB page per command.

## Tests

| What | How |
|---|---|
| Engine, with owners in the test process on ordinary files | `cargo test -p tidehunter --features experimental-distributed,test-utils,test_methods` |
| Interleavings of the lock-free cores | `cargo test -p tidehunter-sync-core --features shuttle` (and `loom`) |
| Storage node process | `cargo test -p tidehunter --features experimental-distributed --test storage_node` |
| Kernel NVMe/TCP | The same with `--test kernel_nvme_tcp -- --ignored --test-threads=1`, against the kernel target of this host |
| The sync system calls: a reported synced frontier, index files before their control region | `cargo test -p tidehunter --features experimental-distributed,test-utils,test_methods --lib -- sync_trace --ignored`, needs `strace` |
| Long crash sweeps | The `Crash Sweeps` workflow |

The kernel tests need root for the test programs only, not for the build:

```bash
CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUNNER="sudo -E" \
  cargo test -p tidehunter --features experimental-distributed --test kernel_nvme_tcp -- --ignored --test-threads=1
```
