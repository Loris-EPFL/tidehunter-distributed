# Kernel path: what the 26.6 us NVMe-oF read and 25-28 us write completion pay for

Status: source analysis; desktop poll-geometry/lifecycle and polled data I/O proof; GCP `nvmeof_floor` and `nvmeof_stage_trace` cells measured three times (diag1 r0 plus reduced-window r1 and r2). No GCP fleet was launched in this task; the diag1 windows and their spend are recorded in `CAMPAIGN-LOG.md`.
Scope: the W4 GCP host kernel, the initiator and target code that a 4 KiB
read and write cross, and the part of the measured completion wait that
polling or a different completion context can remove. The owner page cache
stays the read and write medium: one-sided RDMA reads are excluded because
they cannot read evictable page-cache pages.

## 0. Measured facts used

| Fact | Value | Source |
|---|---|---|
| Host kernel | `5.14.0-687.49.1+2.1.el9_8_ciq.x86_64`, Rocky Linux 9.8, 16 vCPU, `irdma0` | `analysis/w4-export/host-setup/host-0.json` |
| Owner root filesystem | ext4 on `nvme_card-pd` | same (`run_root_fstype`) |
| Engine queue geometry in the campaign | `io_queues` 4, `queue_size` 128, `poll_queues` 0 | campaign deployment; `LiveQueueGeometry::default` |
| Distributed 4 KiB read completion, 2/5 owners | 25.26 / 26.55 us | `RESULTS.md`, `cq_ns / cq_samples` |
| Distributed 4 KiB write completion, 1 owner c1 | 25.06 us | same |
| RDMA read RTT, 1 KiB, 1 QP | 7.27 us typical, p99 7.61 | `out12/02` `.outputs.rdma_read` |
| RDMA send RTT, 1 KiB, 1 QP | 5.45 us typical, p99 6.07-6.53 | `out12/02`, `out12/03` |
| Verbs read, 4 KiB, polled vs event (Nov run) | 8.1 us vs 13.5-14 us | earlier W4 transport run |
| Engine read residual after the completion wait | 4.0-4.8 us | `RESULTS.md` Q1 |
| Owner CPU per put | 3.5-14.6 us/op | `RESULTS.md` Q1 |
| Coordinator CPU per put | 35.1 us/op | same |
| GCP 4 KiB fio read floor, QD1, `io_queues` 4, `poll_queues` 0 | 42,028.6 IOPS, mean 21.416 us, p50 21.120 us, p99 25.984 us; r1/r2 give 42,526.3/42,642.9 IOPS at p50 21.120 us both | `diag1-r1` case `q1-kernel-floor-read-poll0`, `nvmeof_floor_result.json` |
| Same, `poll_queues` 4 | 68,638.6 IOPS, mean 13.066 us, p50 11.712 us, p99 16.768 us at r0; r1/r2 give 57,649.3/57,706.0 IOPS at p50 15.936/16.064 us | case `q1-kernel-floor-read-poll4` |
| GCP 4 KiB fio write floor, QD1, interrupt / polled | p50 21.120 / 16.320 us at r0; interrupt 21.632/21.376 and polled 15.680/15.680 at r1/r2; target page cache, not SSD | cases `q1-kernel-floor-write-poll0` / `poll4` |
| GCP read ceiling for one fio job (4 io queues), QD4 and QD16, either mode | 146,863-154,715 IOPS over three repetitions (615 MB/s at 4 KiB) | same floor cells |
| GCP stage trace, 20,000 4 KiB QD1 reads, initiator interval | mean 21.035 us interrupt and 17.084 us polled at r0; 21.525/17.041 at r1 and 21.316/17.045 at r2 | cases `q1-kernel-trace-read-poll0` / `poll4`, `trace_result.json` |
| Same, target interval | mean 1.032 us interrupt and 1.053 us polled at r0; 1.123/1.092 at r1 and 1.080/1.073 at r2 | same |
| Engine read p50 at c1, interrupt / poll4 | 29.191 / 23.120 us, one owner | `RESULTS.md` diag1 |
| Engine put p50 at c1, interrupt / poll4 | 42.463 / 38.192 us, one owner | same |

The source citations below are line numbers in the CentOS Stream 9 source tag
`kernel-5.14.0-687.el9`, the base of the CIQ build. The exact GCP source is the
CIQ source RPM pinned by `seal/inputs/nvmet-fix-prefix/source.json`
(`kernel-5.14.0-687.49.1+2.1.el9_8_ciq.x86_64`). The GCP owner loads a pinned
patched `nvmet.ko` built from that RPM plus `partial-nowait-read.patch`; line
numbers for `io-cmd-file.c` are from the base tag and the patch hunk below.
The CIQ delta outside the patch was not reviewed line by line [INFERENCE: the
base tag matches the CIQ source for these files except the pinned hunk].

## 1. What a 4 KiB read crosses

### 1.1 Initiator (coordinator)

1. The lane thread enters `io_uring_enter` to submit. With `poll_queues` 0 the
   ring is not IOPOLL, so the request is a normal direct read:
   `blkdev_read_iter` (`block/fops.c:773`) builds a bio; only an IOCB_HIPRI
   read sets `REQ_POLLED` (`block/fops.c:379-386`).
2. blk-mq picks an hctx by operation flags. `REQ_POLLED` selects
   `HCTX_TYPE_POLL` (`block/blk-mq.h:87-95`); without it the request goes to a
   default hctx. The poll hctx exists only when the controller created poll
   queues (`block/blk-mq.c:4399` sets `BLK_FEAT_POLL` when
   `set->nr_maps > HCTX_TYPE_POLL`).
3. `nvme_rdma_queue_rq` (`drivers/nvme/host/rdma.c:1992`) builds the command,
   `nvme_setup_cmd` traces it (`drivers/nvme/host/core.c:1092,1142`), maps the
   data, and posts the capsule with `ib_post_send` (`rdma.c:2045`).
4. Completion context:
   * interrupt queue: the HCA CQ uses `IB_POLL_SOFTIRQ`
     (`rdma.c:478-479`); the CQ handler schedules `IRQ_POLL_SOFTIRQ`
     (`drivers/infiniband/core/cq.c:197`, `lib/irq_poll.c:27-38,78,214`), the
     poll handler runs `nvme_rdma_recv_done` (`rdma.c:1734`) in softirq, then
     `nvme_rdma_complete_rq` (`rdma.c:2111,1164`) and `nvme_complete_rq`
     (`host/core.c:469-473`) end the request. The waiting lane is woken.
   * poll queue: the CQ is `IB_POLL_DIRECT` (`rdma.c:474-476`); the driver
     exposes `nvme_rdma_poll` (`rdma.c:2141`) and the block layer calls it
     from the submitting task through `blk_mq_poll` (`block/blk-mq.c:5167`),
     `blk_hctx_poll` (`:5140`), `bio_poll` (`block/blk-core.c:932`) and
     `iocb_bio_iopoll` (`:978`, installed as `block/fops.c:913`). io_uring
     reaches it from `io_iopoll_check` (`io_uring/io_uring.c:1511`) and
     `io_do_iopoll`; the ring sets `IOCB_HIPRI` only when the file is O_DIRECT
     and has `->iopoll` (`io_uring/rw.c:825-829`). The CQ is processed by
     `ib_process_cq_direct` (`cq.c:138`) in the caller's context.
   Our namespace is opened O_DIRECT (`tidehunter/src/distributed/nvmeof/
   live_namespace.rs:287-290`), so the ring can use IOPOLL. `LiveIo::new`
   already creates the polled ring with `IORING_SETUP_IOPOLL`
   (`live_io.rs:465-476`), and `live_read.rs:2485-2505` creates it when
   `poll_queues > 0`. The campaign simply ran `poll_queues` 0.

So the current read pays: one submission syscall, one SEND, one HCA interrupt
and an `IRQ_POLL` softirq on the initiator, one wake of the lane thread, then
the CQE. A poll queue removes the interrupt, the softirq and the wake, and
reaps the CQE in the same task that waits.

### 1.2 Target (owner)

1. The HCA receives the capsule SEND. The nvmet-rdma CQ is always
   `IB_POLL_WORKQUEUE` (`drivers/nvme/target/rdma.c:1275`), so the comp
   handler queues `ib_cq_poll_work` on `ib_comp_wq` (`cq.c:203-208,178,
   261-262`). This is a task-context wake, not softirq.
2. `nvmet_rdma_recv_done` (`target/rdma.c:1019`) takes the command;
   `nvmet_rdma_handle_command` (`:967`) calls `nvmet_req_init`
   (`target/core.c:1152`, trace at `:1207`) and `nvmet_rdma_map_sgl`.
3. For a host read the target executes the file command without a data-in
   step (`nvmet_rdma_execute_command`, `target/rdma.c:943`): the file backend
   `nvmet_file_execute_rw` (`target/io-cmd-file.c:218`) first tries
   `nvmet_file_execute_io(req, IOCB_NOWAIT)` when the file has `FMODE_NOWAIT`
   and no mempool vector was needed (`:244-248`). ext4 sets `FMODE_NOWAIT`
   (`fs/ext4/file.c:877`). On a page-cache hit the copy runs inline in the
   workqueue context; on `-EAGAIN`/`-EOPNOTSUPP` the request is queued to
   `buffered_io_wq` (`io-cmd-file.c:209-215`), which is a second task-context
   hop. The pinned GCP patch adds one condition after
   `nvmet_file_submit_bvec`: a `NOWAIT` read that returns a positive short
   length also returns false and takes the `buffered_io_wq` hop
   (`partial-nowait-read.patch`, base source around line 175). The patch does
   not change the full inline read; it only removes the short-read completion.
4. `nvmet_req_complete` (`target/core.c:800`, trace `:790`) calls
   `nvmet_rdma_queue_response` (`target/rdma.c:709`) which posts an
   RDMA_WRITE with the read data plus a SEND response. The target CQ
   completions for that data and send are again workqueue work
   (`nvmet_rdma_write_data_done` `:779`, `nvmet_rdma_send_done` `:693`).

### 1.3 Write

A host write pays the same capsule SEND and target workqueue receive. The
target then posts an RDMA_READ to pull the data into its buffer
(`nvmet_rdma_execute_command`, `target/rdma.c:943`); its completion runs
`nvmet_rdma_read_data_done` (`:746`) in the same workqueue, then the file
backend tries the inline `IOCB_NOWAIT` write into the ext4 page cache
(`io-cmd-file.c:244-248`) and completes with SEND. A miss or page-lock
`EAGAIN` takes the `buffered_io_wq` hop. The initiator's CQ completion is the
same softirq or poll context as a read. The page-cache write makes the entry
durable against process crash once dirty; writeback is asynchronous and not
part of the completion.

## 2. Remove or not

| Cost | Removable? | Expected gain on one 4 KiB op | Evidence / cell |
|---|---|---|---|
| Initiator HCA interrupt, `IRQ_POLL` softirq, lane wake | **Yes**, configuration: `poll_queues` 1..4 plus the IOPOLL ring already in the engine | **Measured** fio p50 at QD1 drops 9.41 us at r0 (21.120 to 11.712) and 5.06-5.18 us at r1/r2 (to 15.936-16.064); 6.07 us of the engine read c1 p50 (29.191 to 23.120); 4.27 us of the engine put c1 p50 (42.463 to 38.192) against a 5.70-5.95 us write-floor drop at r1/r2 | `nvmeof_floor` read/write, poll 0 vs 4, QD 1/4/16; diag1 and R1b poll cells |
| Initiator submission work (map, post) | No. One SEND and one `ib_post_send` remain | 0 | floor polled vs interrupt at QD 1 |
| Target CQ workqueue wake per completion (recv, data, send) | **Only with a kernel change**: nvmet-rdma hardcodes `IB_POLL_WORKQUEUE`; `IB_POLL_SOFTIRQ` or a dedicated busy-poll thread would remove a task wake | **Measured** target `nvmet_req_init`->`nvmet_req_complete` is 1.032 us mean interrupt and 1.053 us polled at r0; r1/r2 give 1.123/1.080 and 1.092/1.073, so at most ~1.1 us per op | diag1 and R1b `nvmeof_stage_trace`, target intervals |
| Target file-backend `buffered_io_wq` hop | Avoidable per operation (page-cache hot, `IOCB_NOWAIT` succeeds); not removable in general (page lock, allocation) | **Bounded**: the whole target interval is 1.03-1.12 us, so any hop inside it is smaller; the trace does not separate the hop | diag1 and R1b target intervals; the completing comm is a workqueue kworker |
| Owner page-cache copy and command processing | No: this is the read/write medium | 0 | target interval floor |
| Wire legs: capsule SEND, RDMA_WRITE/READ data, response SEND | No | 7.3 us read RTT floor, 5.5-11 us write send floor | `ib_read_lat`/`ib_send_lat` receipts |
| A userspace two-sided owner RPC | Not indicated for a target-only change: the target work is ~1 us; it also replaces the initiator path, so it must be judged on the initiator side | see §4 | diag1 trace + run 10 |

Ordered conclusion: the only certain, code-free removal is the initiator
interrupt path, measured 9.41 us of fio p50 at QD1 and 6.07 us of the engine
read c1 p50. The target workqueue is the next
largest candidate but needs a kernel patch; the file-backend extra hop is
already avoidable when the page cache is hot. Wire RTT and the owner copy are
irreducible under the page-cache rule.

## 3. Desktop proof (nvme-tcp, poll queues 1-4)

`experiments/gcp-rdma/nvmeof_poll_proof.py` runs the maintained engine
qualification proof from a privileged container against the host kernel:
the same `--experimental-live-nvmeof-qualification` client the CI uses. It
proves, for each cell, connect, scalar writes/deletes, mixed batches,
checkpoint iteration, flush/reopen, abrupt tail recovery, fence/write
protection, target reuse, abrupt controller adoption, and a real
write-controller and read-controller loss with resume (when controller loss is
enabled). `_admit_kernel_geometry` then checks `queue_count = io_queues +
poll_queues + 1` and `sqsize = queue_size - 1` on the controller the engine
recorded, so a controller built with different geometry fails the cell.

| Run | Geometry | Tier | Result |
|---|---|---|---|
| run1/run2 | poll 1, `io_queues` 1, `queue_size` 32 | native | pass after creating `/run/lock` in the container |
| run3 | poll 1, 2, 3, 4 | native | all pass; configfs restored; no controller left |
| run5 | poll 1 | native | pass (8-cell run aborted by a driver path bug, fixed) |
| run6 | poll 1, 2, 3, 4 | native + synchronous | 8/8 cells pass, controller loss in every cell, `complete: true` |
| run10 | poll 4 + `polled_writes` | native + synchronous | 2/2 cells pass, controller loss in every cell |
| run7, run9 | poll 4, trace armed | native | trace capture; 1.34M and 353k real trace lines parsed |

Defects found: the container needs `/run/lock` for the owner configfs scope
lock (`open configfs scope lock ... No such file or directory`); the driver
reused one directory per tier across poll values; a shared desktop can hold
another owner's nvmet objects, so the check and cleanup are scoped to this
cell's service pair, never a global before/after inventory. No engine defect
was found in the polled paths; no default was changed.

Real-trace parser proof (run9, desktop kernel 6.18.38): the collector kept
4,192 lines for the cell's controller and owner file (`nvme1c1*` and the
`/var/lib/th-reh/ext4/kernel-path` device path; the desktop enumerates
multipath names, so the GCP collector must read the connected namespace's
sysfs disk name, not assume `nvmeXnY`). The parser produced 797 host
intervals and 1,099 target intervals. Sample pair, same host so the clocks
are comparable but the parser still does not subtract them: `cmdid` 13,
`qid` 1, read, host `nvme_setup_cmd`->`nvme_complete_rq` 63.0 us with
submitter pid 911927 and completing pid 961220, target
`nvmet_req_init`->`nvmet_req_complete` 22.0 us on one kworker. The 256
reported errors are the buffer edge (completions whose submits fell outside
the kept window); the GCP cells arm before the workload and use kernel
event filters, so the edge is bounded. The unfiltered run7 trace (1.34M
lines) was dominated by another owner's local disk traffic, which is why a
collector must set per-event filters or accept the buffer cost.

### 3.1 Polled writes

The qualification proof exercises the write path through leased frames. With
`polled_writes: true` and `poll_queues > 0`, the write queue's `LiveIo` is
IOPOLL (`live_client.rs:2791-2795`) and validation requires a poll queue
(`live_client.rs:251-256`). The write cell repeats the same checks with that
arm; it is not a default. Run 10 ran both tiers and passed all checks with
`polled_writes: true`, `poll_queues` 4 and controller loss enabled, so the
write ring is created and the checks pass; its completion context was not
traced (see §3.2).

### 3.2 Polled data I/O: proven on the desktop live route

The first desktop qualification cells carried only namespace probes on the
poll qids, so they proved poll geometry and lifecycle, not data I/O. The
follow-up proof ran the real kv-research cells: Q1 read-uniform c1 and
put-new c1 through the distributed backend, one owner, `live_io_queues` 1,
`live_io_queue_size` 128, `live_poll_queues` 4, `live_polled_writes` true,
20,000 measured operations and 2,048 warmup operations per cell. A privileged
sidecar armed the host `nvme`/`nvmet` events with `disk != "nvme0n1"` and a
64 MiB buffer; the host ran `rehearse_kv.py` with the two jobs; the sidecar
collected after teardown. Both cells passed and teardown was empty.

Trace result (2 cells, 245,956 lines, 61,481 host intervals, 61,464 target
intervals, 27 buffer-edge errors):

| qid | role | intervals |
|---|---|---:|
| 0 | admin/control | 363 |
| 1 | default interrupt queue | 466 |
| 2-5 | poll queues | 5,877 / 2,851 / 46,752 / 5,172 |

Polled data, task context (`flags_complete` `.....`, completing thread not
`<idle>` or `kworker`), qid 2-5, opcode read or write: **54,643** intervals.

* Reads: **22,011**, completing in `kv-research` (22,003) or
  `kv-research-qua` (8), submitting pid equal to completing pid. By qid:
  2 500, 3 2, 4 20,056, 5 1,453. That matches the 20,000 measured + 2,048
  warmup reads, and is the inline ring (W1 measured 993,920 of 1,000,000
  inline reads at c1).
* Writes: **32,632**, completing in `value-wal-tcp` (32,627) or
  `kv-research-shu` (5), submitting pid equal to completing pid. By qid:
  2 4,709, 3 2,155, 4 23,517, 5 2,251. That is the leased write ring, IOPOLL
  because `polled_writes` is true.
* One read example: qid 4, `cmdid` 8,317, `kv-research`, submit pid equal to
  complete pid, flags `.....`, service 24.0 us. One write example: qid 2,
  `cmdid` 49, `value-wal-tcp`, flags `.....`, service 33.0 us.

The kernel trace filter worked: every `disk=` value is the connected
namespace (`nvme1c1n1`-`nvme1c1n3`) or the owner file prefix
(`/var/lib/th/reh-kp-pol...`); there is no `nvme0n1` line. The default queue
qid 1 carries only 466 intervals, all control/namespace traffic.

These are one Q1 read-uniform c1 cell and one put-new c1 cell at
`poll_queues` 4, 20,000 measured operations and 2,048 warmup operations each.
No `poll_queues=0` control ran in this window. The claim holds because only
IOPOLL requests are routed to qid 2-5; the negative control (data on qid 1 in
softirq, zero on qid 2-5) is still owed and is a GCP cell.

So polled data reads and writes complete on poll qids in task context. The
kernel and engine support the path; no engine defect was found. The remaining
limit was coverage, not correctness: the lane ring used by `get_many` and the
group read path was created with `polled=false` (`live_read.rs:2477`). It is
now created polled when `poll_queues > 0`, and `wait_ready` takes a bounded
spin branch for IOPOLL rings because their CQEs post only inside an
`io_uring_enter` (`live_read.rs:315-452`). A get_many-32 cell at
`poll_queues` 4 proves lane-worker completions on qid 2-5 (result below).
The lane change passes the nvmeof (169 tests) and `tcp::live_read` (77
tests) filters and all four clippy configs on the desktop. A `get_many` poll
A/B is the W4-K cell.

### 3.3 get_many lane polling: proven on the desktop

One `get-many-32-s64-c1-o1` cell, 512 calls of 32 keys at 64 B, one owner,
`live_io_queues` 1, `live_poll_queues` 4, `read_lanes` 4, built from revision
`469776f9` (tree `3b9156...`). `nvmeof_kv_poll_probe.py` armed the same
trace filters; the cell passed and teardown was empty (0 containers, 0 nvmet
ports, 0 subsystems after the run).

* Lane workers `wal-live-read-0` / `-1` / `-2` / `-3` completed **8,482**
  reads on qid 2-5 in task context: 2,144 / 2,097 / 2,076 / 2,165.
* The scalar inline path completed only 19 reads in this get_many cell
  (`kv-research`), plus 3 qualification reads.
* The leased write ring completed 7,280 writes (`value-wal-tcp`), plus 3
  shutdown writes.
* Total polled data intervals: **15,787**; qid split 0/1/2/3/4/5 =
  178 / 178 / 9,846 / 2,272 / 7,340 / 6,265.
* Example: qid 4, `cmdid` 65, `value-wal-tcp`, flags `.....`, service
  59.0 us; a lane read sample is in the trace.

This proves the lane (get_many/group) ring polls when `poll_queues > 0`:
four lane workers reaped data completions on poll queues in their own task
context. The `poll_queues` 0 path is unchanged (the lane ring is created
with `polled=false` and `wait_ready` takes the original `poll(2)` body).
`nvmeof_kv_poll_probe.py --require-comm wal-live-read-` now fails a run
unless a lane worker has polled data; the saved trace has 8,482 such rows, so
scalar inline reads cannot satisfy the gate. The proof harness is
`experiments/gcp-rdma/nvmeof_kv_poll_probe.py`; it runs the two cells through
`rehearse_kv.py`, arms the filters, collects after teardown, and fails when
no data read or write completes on a poll qid in task context. The binary
package names source revision `f343907288bca73d6f73f63795f69469c23d2ed9`
(`tree_sha256` `d1820e14a352e2b0a6813b31ada0dc35ccf61dd21db5bfb88d1f063d51249a61`)
in `~/th/fl/package/package/source.json`; the run's explicit source labels were
PutPath's and do not name that package. The trace and counts above are
independent of the label.

## 3.4 GCP diag1 measurements

The diag1 window ran both cell kinds across the coordinator host and one owner
host (`z4m-highmem-16`, kernel `5.14.0-687.49.1+2.1.el9_8_ciq.x86_64`). The
reduced window (R1b, revision `3e6a0a89`) repeated every floor and trace cell
twice, so three repetitions exist.

Floors: one fio job, 4 KiB O_DIRECT, 30 s per point, `io_queues` 4,
`queue_size` 128, target file page-cache resident. Cells are r0 (diag1) /
r1 / r2.

| Pattern | Mode | QD | IOPS r0 / r1 / r2 | p50 us r0 / r1 / r2 |
|---|---|---:|---|---|
| read | interrupt | 1 | 42,028.6 / 42,526.3 / 42,642.9 | 21.120 / 21.120 / 21.120 |
| read | interrupt | 4 | 150,578.3 / 154,026.5 / 154,714.8 | 24.704 / 23.680 / 23.680 |
| read | interrupt | 16 | 150,705.9 / 152,159.2 / 149,242.4 | 102.912 / 102.912 / 104.960 |
| read | poll4 | 1 | 68,638.6 / 57,649.3 / 57,706.0 | 11.712 / 15.936 / 16.064 |
| read | poll4 | 4 | 147,578.1 / 147,436.1 / 146,862.9 | 25.984 / 25.984 / 25.984 |
| read | poll4 | 16 | 148,151.3 / 148,497.4 / 152,559.4 | 108.032 / 107.008 / 102.912 |
| write | interrupt | 1 | 42,955.5 / 42,290.4 / 42,350.0 | 21.120 / 21.632 / 21.376 |
| write | interrupt | 4 | 172,461.9 / 172,704.8 / 170,863.6 | 21.376 / 21.632 / 21.632 |
| write | interrupt | 16 | 498,267.6 / 498,279.0 / 501,345.5 | 29.824 / 29.824 / 29.824 |
| write | poll4 | 1 | 57,054.2 / 58,826.1 / 58,669.2 | 16.320 / 15.680 / 15.680 |
| write | poll4 | 4 | 224,439.0 / 223,997.1 / 225,589.3 | 16.320 / 16.512 / 16.192 |
| write | poll4 | 16 | 616,986.7 / 596,344.0 / 594,174.1 | 23.680 / 24.704 / 24.704 |

Reading: the read ceiling is 146,863-154,715 IOPS for one fio job across the
four io queues at QD4 and QD16, in both modes; the measurement does not
separate the fio thread, the host queues and the target file backend. Polling
removes only the QD1 penalty, and that gain is smaller than the r0 point alone
suggests: r0 gives 21.120 to 11.712 us and 42,028.6 to 68,638.6 IOPS, but r1
and r2 give 21.120 to 15.936-16.064 us and 42,526.3-42,642.9 to
57,649.3-57,706.0 IOPS (+35.3-35.6%). The r0 polled point is 19.1% above the
r1/r2 pair and is an outlier; use r1/r2. The QD16 read p50 of 103-108 us with
flat IOPS is queueing at that ceiling. Write rows are buffered page-cache
writes, not SSD writes, so their rates rise with depth.

Stage trace: 20,000 4 KiB QD1 reads per mode, ftrace armed on
`nvme_setup_cmd`/`nvme_complete_rq` and
`nvmet_req_init`/`nvmet_req_complete`. Per-host clocks, never subtracted. The
timestamps are 1 us ticks, so the quantiles carry ±1 us resolution and the
target interval is a lower-resolution bound.

| Mode | Rep | Initiator interval mean / p50 / p99 | Target interval mean / p50 / p99 | Initiator completion | Target completion | Queues |
|---|---|---|---|---|---:|---|
| interrupt | r0 | 21.035 / 21 / 21 us | 1.032 / 1 / 1 us | `ksoftirqd/13` 19,613, `ksoftirqd/15` 370 | `kworker/14:2H` 19,629, `kworker/8:1H` 371 | qid 1 (19,629), qid 3 (371) |
| interrupt | r1 | 21.525 / 21 / 25 us | 1.123 / 1 / 2 us | `ksoftirqd/8` 15,746, `ksoftirqd/15` 4,240, `irq/98-irdma-00` 10 | `kworker/9:1H` 15,756, `kworker/8:1H` 4,244 | qid 4 (15,756), qid 3 (4,244) |
| interrupt | r2 | 21.316 / 21 / 26 us | 1.080 / 1 / 2 us | `ksoftirqd/8` 19,978, `irq/98-irdma-00` 22 | `kworker/9:1H`, 20,000 | qid 4 (20,000) |
| poll4 | r0 | 17.084 / 17 / 17 us | 1.053 / 1 / 1 us | `fio`, CPU 8, 20,000 | `kworker/11:1H`, 20,000 | qid 5 |
| poll4 | r1 | 17.041 / 17 / 19 us | 1.092 / 1 / 2 us | `fio`, 20,000 | `kworker/10:1H`, 20,000 | qid 5 |
| poll4 | r2 | 17.045 / 17 / 20 us | 1.073 / 1 / 2 us | `fio`, 20,000 | `kworker/12:1H`, 20,000 | qid 7 |

Reading: the target stage is 1.03-1.12 us in every repetition and completes on
a workqueue kworker; the initiator stage is 21.0-21.5 us interrupt and 17.0 us
polled and completes in softirq or in the fio task. The trace probes add about
1.0-1.1 us: the polled initiator interval (17.041-17.045 us) is 1.0-1.1 us
above the r1/r2 polled floor (15.936-16.064 us), and the two trace repetitions
agree. The diag1 r0 polled floor of 11.712 us is 3.4-4.3 us below the r1/r2
floors and is not used.
Against the engine, the read c1 p50 is 29.191 us interrupt (8.07 us above the
21.120 us floor) and 23.120 us poll4 (7.06-7.18 us above the 15.936-16.064 us
floor); the put c1 p50 is 42.463 us (20.83-21.34 us above the 21.120-21.632 us
floor) and 38.192 us (21.87-22.51 us above the 15.680-16.320 us floor). The target
file backend is therefore not the residual; the initiator stack, the fabric and
the engine are.

## 4. Two-sided userspace owner RPC

Run 10 measured the owner verbs RPC at 27.5 us adaptive and 21.9 us with
busy-poll, using one client core and three owner cores. Those are RTT-only
numbers; the current kernel path's completion is 25-26 us with the owner page
cache as the medium and with the fabric, block and file work already included.
A two-sided RPC would remove the target CQ workqueue, but it must reimplement
the page-cache read/write, fencing, controller adoption and recovery that the
kernel target already provides, and it would still pay a userspace copy and
the wire RTT. Its optimistic ceiling is 21.9 + engine 4.8 = 26.7 us, which is
not better than the kernel path once the initiator poll queue removes 4-6 us
[INFERENCE: run 10 is a different placement and an RTT, not an end-to-end
read]. The stage trace over three repetitions now shows the target stage is
1.03-1.12 us of a 21.0-21.5 or 17.0-17.1 us initiator interval, so the target
workqueue is not more than half
of the residual and a target completion-context change is not worth doing. The
trace does not judge the userspace RPC itself: that RPC also replaces the
initiator path, which is the larger interval, so its case rests on the
initiator-side saving. It is untested on this engine; run10's busy-poll 21.96 us
is the only comparable figure and it is a different placement and engine.

## 5. Cells for the GCP matrix

Sent to `FairMatrix3`; both are distributed-only, one repetition, no native
twin. diag1 ran 4 floor cells (read/write x poll 0/4, 30 s per QD) and 2 trace
cells (read x poll 0/4, 20,000 operations). Not run: poll 1 and 2, the write
trace, and the 240 s/300 s durations.

* `nvmeof_floor`: one owner namespace, 4 KiB fio at QD 1/4/16, `--hipri=1`
  only on polled cells, owner page-cache hot, per-QD p50/p99/p999/mean.
* `nvmeof_stage_trace`: host
  `nvme_setup_cmd`/`nvme_complete_rq` and target
  `nvmet_req_init`/`nvmet_req_complete` armed for a bounded 4 KiB workload;
  per-host intervals from `nvmeof_path_probe.parse_trace`; cross-host clocks
  are never subtracted. At collection time the controller passes
  `ctx.trace_filters(role)`; `trace_arm_shell` writes the reviewed filter to
  the named event before it enables it, and `trace_collect_shell` clears it.
  Filter syntax is checked against a safe character set. The measured values are
  in §3.4.

`nvmeof_path_probe.py` carries the fio command builders, the fio JSON
latency parser, the trace arm/collect shell and the interval parser. Unit
tests: `test_nvmeof_path_probe.py` (9 tests, pass on the desktop Python 3.11).
The parser is checked on a synthetic host/target pair and on the real
desktop trace captures in run7 and run9.

Wiring for `LaunchGuard` (owner of `cloud_controller.py`):
`run_fio_live_nvme` currently hardcodes `--nr-io-queues 1 --queue-size 64`
and does not pass `--hipri`. Add `queue_geometry` and `io_mode` to the
`fio_floor` job, pass `--nr-poll-queues` to
`experiments/nvmeof/campaign_targets.py host-connect`, and call
`nvmeof_path_probe.fio_argv` instead of the local builder; dispatch
`nvmeof_floor` before `fio_floor` in `run_floor_case`. The trace cells need a
new `run_stage_trace` dispatch that arms before the workload and collects
after it on both roles, with `trace_filters` returning the controller id of
each role (host `ctrl_id`, target `ctrl_id`) so the buffer holds only this
cell.

## Desktop io_poll caveat and the lane capability probe

On the desktop, owner and coordinator run on one host. The owner's commissioning
controller connects with `LiveQueueGeometry::default()` (`live_target.rs:926`),
so it can create the multipath head for a re-provisioned database before the
coordinator's poll controller attaches. A multipath head stacks path limits, so
one non-poll path clears `BLK_FEAT_POLL` on the head. Measured poll 4:
`/dev/nvme1n*` had `queue/io_poll=1`, `/dev/nvme2n1` after reprovision had
`io_poll=0` while its controller readback was still `queue_count=6 sqsize=31`.
On GCP the owner and coordinator are separate hosts, so the coordinator's heads
should stack only its poll controllers; GCP must show
`lane_poll_unsupported_grants_total=0` in every diag cell. A non-zero value means
that cell ran a lane grant on an interrupt ring and is not poll-qualified.

The lane reads the opened block device's `queue/io_poll` per grant. `1` selects
the IOPOLL ring; `0` selects the interrupt ring and increments
`lane_poll_unsupported_grants_total`; a missing attribute is unsupported in
production: the grant uses the interrupt ring and only `cfg(test)` fixtures keep
their configured polled ring. The event is logged once with the device name. This is a kernel-capability probe, not a fallback that hides the result: the counter is exported in the live receipts and the diag cell must check it.
