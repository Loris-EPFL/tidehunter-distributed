# NvmetReadErr report — NVMe-oF read failures, desktop lab (boot 2026-12-07 01:44:34 local)

Status: FINAL (diagnosis). Root cause CONFIRMED (§0). Engine-side bounded read retry is owned
by the parent in `scratch/Wave3/read-retry` (branch `wave3/72-nvmeof-read-retry`, base
wave3/64@6dda7055); I did not edit that worktree. §7 holds implementation pointers from my
survey; §8 an upstream kernel patch suggestion (diff text only). Inferences are marked (I).

Sources: desktop journal (`journalctl -k -b`), transport3 `run.log`, readtail raw artifacts
(`~/Desktop/PDM/TideHunter/scratch/Wave3/analysis/readtail/desktop-2026-12-07/r1/raw/`),
readtail fixture (`/var/lib/th-reh/ext4/lab-readtail/reh-readtail1`), kernel v6.18 source
(torvalds/linux v6.18), tidehunter worktrees `scratch/Wave3/fi8` and `scratch/Wave3/read-retry`.

## 0. Confirmed root cause (PROVEN): NOWAIT partial positive read → `nvmet_file_io_done` → `errno_to_nvme_status(positive)` → INTERNAL|DNR (+MORE via `nvmet_set_error`)

Kernel defect in the nvmet file backend's IOCB_NOWAIT path:

- For `buffered_io` namespaces, `nvmet_file_execute_rw` first tries
  `nvmet_file_execute_io(req, IOCB_NOWAIT)` when the backing file has `FMODE_NOWAIT` (ext4
  does).
- A buffered read with IOCB_NOWAIT returns a PARTIAL positive count when leading pages are in
  the page cache and a later page is not: `filemap_read` returns `already_read` instead of
  `-EAGAIN`.
- nvmet only treats `-EAGAIN`/`-EOPNOTSUPP` as "retry without NOWAIT in the workqueue"
  (`io-cmd-file.c` `nvmet_file_execute_io` switch). A short positive count goes to
  `nvmet_file_io_done` → `ret != transfer_len` → `errno_to_nvme_status(positive)` → default
  branch → `NVME_SC_INTERNAL` (sc 0x6) | DNR; `nvmet_set_error` adds the MORE bit. Host does
  not retry (DNR) → EIO to the reader.
- Desktop repro (Main, ext4 lab mount, user space): 1 MiB file, `FADV_DONTNEED` +
  `FADV_RANDOM`, read page 0, then `preadv2(8192, RWF_NOWAIT)` → 4096. (Main-provided.)
- Upstream master still has the bug: commit 1738de07 "nvmet: handle short reads and writes in
  the file backend" (2026-11-16) only maps short completions to -EIO. (Main-provided; not
  independently verified.)
- Writes are unaffected: ext4 NOWAIT writes return -EOPNOTSUPP, so they take the workqueue
  path. (Main-provided.)
- My independent source trace matches exactly (§1): `io-cmd-file.c:104-116`
  (`nvmet_file_io_done`), the NOWAIT attempt in `nvmet_file_execute_rw`,
  `target/core.c:52-75` (`errno_to_nvme_status` default → `NVME_SC_INTERNAL|DNR`),
  `target/core.c:745-772` (`nvmet_set_error` MORE bit).

Consequence: every observed `sc 0x6` event (connect-time probes and engine-path reads) is
explained without any file shrinking — a read that straddles a cached/uncached page boundary
in a cold range fails, and DNR suppresses host retry. The fence/adopt correlation in §3 is
temporal, not causal.

## 1. Mechanism chain (verified against kernel v6.18 source)

Status decode (include/linux/nvme.h): `NVME_SC_INTERNAL = 0x6` (:2088), `NVME_STATUS_MORE =
0x2000` (:2230), `NVME_STATUS_DNR = 0x4000` (:2231). Full status word 0x6006.

Target side (nvmet file backend; `buffered_io=1` set by tidehunter,
`nvmeof/live_target.rs:863` `self.put(&ns.join("buffered_io"), "1")`):

1. `ns->size` is frozen at namespace enable: `nvmet_file_ns_revalidate`
   (`drivers/nvme/target/io-cmd-file.c:16-19`), called from `nvmet_file_ns_enable`
   (:33-50). Not re-read per command.
2. Bounds check uses `ns->size`: `nvmet_file_execute_io` (`io-cmd-file.c:117-131`):
   `pos + transfer_len > ns->size` → `-ENOSPC` → `NVME_SC_CAP_EXCEEDED | DNR` (sc 0x81,
   `target/core.c:57-59`). An observed sc 0x6 therefore proves the read was inside the
   advertised ns size — with §0 confirmed, the file itself never had to be short.
3. Short completion → error: `nvmet_file_io_done` (`io-cmd-file.c:104-116`):
   `if (unlikely(ret != req->transfer_len)) status = errno_to_nvme_status(req, ret);`
   A short positive return hits the `default` branch (`target/core.c:69-74`) →
   `NVME_SC_INTERNAL | NVME_STATUS_DNR`.
4. MORE bit: `nvmet_set_error` (`target/core.c:745-772`) records an error-log slot
   (`errno_to_nvme_status` sets `error_loc` = opcode offset, `target/core.c:72`) and ORs
   `1 << 14` into the CQE status → host prints `Internal Error (sct 0x0 / sc 0x6) MORE DNR`. ✓
5. DNR → host does not retry → EIO surfaces to userspace.
6. Latent defect (flagged, distinct signature): `ret == 0` (read entirely at EOF, or a fully
   cold NOWAIT read returning 0) maps to case 0 → `NVME_SC_SUCCESS` (`target/core.c:55-56`):
   the command completes successfully with the host data buffer never filled. (I: a fully cold
   probe attempt would fail silently this way; the host then sees a 0-byte completion, which
   the engine maps to `UnexpectedEof "short namespace read"`, `live_io.rs:1527-1531`.)

Host-side prints: `nvme_log_error` (`drivers/nvme/host/core.c:336-360`, prints
`ns->disk->disk_name`); `blk_print_req_error` (`block/blk-mq.c:849-861`); `Buffer I/O error
... async page read` = `buffer_io_error` from `end_buffer_async_read` (`fs/buffer.c:131,271`)
for page-cache reads of the HEAD device.

Multipath naming (why dmesg shows `nvmeXcYnZ`): with multipath enabled and ≥2 paths to one
subsystem (the `-host` and `-commission` controllers connect to the same subsystem/nsid), each
per-path gendisk is named `nvme%dc%dn%d` and marked `GENHD_FL_HIDDEN`
(`drivers/nvme/host/core.c:4144-4161`). Hidden disks get no /dev node (verified: desktop
`/dev/nvme*` has no `c` devices), and no ns char device is created for multipath heads
(`core.c:4183-4184`). So `nvme5c5n1` is a hidden path disk under head `nvme5n1`, not a char
device. I/O path: app → head `nvmeXnY` → `nvme_ns_head_submit_bio`
(`drivers/nvme/host/multipath.c:511-548`) → path disk → nvme-tcp → target.

`block nvmeXnY: no available path - failing I/O` = `multipath.c:542` (all paths gone →
`bio_io_error`). Class separation: Buffer I/O errors co-timed with `no available path`
(01:54:57, 01:58:06, 02:07:16 windows) are teardown/commission artifacts (head lost its only
path mid-read); they are NOT target failures. Errors co-timed with live controllers and an
`sc 0x6` line are the §0 bug.

## 2. Who issues the reads (probe-issuer note, brief)

Engine path (verified): owner write-core thread `value-wal-tcp`
(`remote_db/write_core/worker.rs:102`), stage `live_inline_read`
(`remote_db/pending_read/live_inline.rs:42`, stage string `:455`), submitted via io_uring on
the head device. Flags 0x2a00000 decode (include/linux/blk_types.h `enum req_flag_bits`,
REQ_OP_BITS=8) to `REQ_NOWAIT (21) | REQ_ALLOC_CACHE (23) | REQ_DRV (25)`. The 02:10:56 RCU
splat trace (`io_uring_enter → io_iopoll_check → iocb_bio_iopoll → blk_hctx_poll →
nvme_tcp_poll → lock_sock_nested → schedule`, Comm `value-wal-tcp`) confirms the io_uring
poll path.

Connect-time probes (LBA 0/8blk, 4/3blk, 8/7blk, 16/48blk, 40/120blk, 68/28blk; flags
0x2080700 = `REQ_FAILFAST_DEV|TRANSPORT|DRIVER (8-10) | REQ_IDLE (15) | REQ_DRV (25)`): same
confirmed kernel bug — cold page cache at connect time, a leading page cached and a later
page not → partial positive completion → sc 0x6. Issuer NOT identified; identity matters
only as the source of cold buffered reads, not for the fix. Ruled out: userspace NVMe
passthrough (no ns char devices exist for multipath heads; `NVME_IOCTL_IO_CMD` on a ctrl
char device is refused with multiple namespaces, `drivers/nvme/host/ioctl.c:817`); kernel
partition scan of the head (`GD_SUPPRESS_PART_SCAN` on head disks, `multipath.c:768`).
Remaining candidates (I): udev/blkid/lsblk buffered probes against the head — consistent
with the `Buffer I/O error ... async page read` lines at device start/end blocks 0/1/2 and
65413/65476/65520, which a suppressed head scan cannot produce; or partition scan of
hidden path disks at ns-attach time (not verified in source). The `REQ_DRV` setter was not
found in the downloaded host/target/block sources; both classes carry bit 25, so it cannot
distinguish them. Issuer identity does not change the fix: the engine-side retry (§7)
covers engine reads; probe failures are log noise once §0 is fixed upstream or the cache warms.

## 3. Timeline (facts; all sc 0x6 events explained by §0)

Boot 01:44:34.3. loop0 (ext4, 1468006400 B) mounted /var/lib/th-reh/ext4 01:44:46-47; no
loop/ext4 errors afterwards (verified).

- v0a1 (transport3): 01:54:47-02:06:19, `kerr=55`. Bursts at cell boundaries: 01:54:57 (LBA
  68/28 nvme1c1n2; LBA 16/48 nvme3c3n3, nvme5c5n1; Buffer I/O nvme5n2/n3 during `no
  available path`), 01:55:00, 01:55:51-01:56:02, 01:56:09, 01:58:06, 01:59:46, 02:00:23-24,
  02:01:27, 02:02:03 (first LBA 0/8blk + 40/120blk), 02:03:13, 02:03:30, 02:03:47 (first LBA
  4/3blk), 02:03:58. Cells still PASSed (probe/teardown-class errors).
- readtail: r0 db-3d2fc097 hosts connect 02:06:36 (uptime 1321.96-1322.12), nsids 2/3 added
  02:06:36-37; r0 run.json clean 02:07:33.6. r0 host controllers removed 02:07:15.2-15.9
  (1360.87-1361.57); commission controllers connect+disconnect 02:07:16.0-16.1
  (1361.743-1361.82, ~8-18 ms) with `no available path` + Buffer I/O errors on nvme5n2/n3
  (blocks 1, 65520). r1 db-8ea237cc: nsid 1 added 02:07:35.03 (1380.9256), hosts connect
  02:07:35.2-36.9, nsids 2/3 through 02:07:36.9. **Engine EIO 02:07:36.83 (uptime
  1382.5528): `nvme5c5n1: Read(0x2) @ LBA 5031, 2 blocks, Internal Error (sct 0x0 / sc 0x6)
  MORE DNR`, sector 40248, flags 0x2a00000.** r1 hosts removed 02:08:06-07; r1 commission
  02:08:12-13. summary.json: teardown not empty, "client quiescence unconfirmed; shared owner
  data retained", live owners retained for all 5 nodes.
- ReadTail2 epoch-verified owner-0 log (r1): process start 02:07:34.16 (pid 60362); `fence`
  02:07:35.68 (handle_ms=1028); `adopt_live_extent close=false id=7` 02:07:36.47; EIO
  02:07:36.83. Owner processes restart per repeat (r0 pid 55828, start 02:06:34.8); containers
  persist. The EIO needs no file shrink (§0): the 8 KiB read at byte 20,606,976 straddled a
  page-cache boundary in a cold range.
- p1a1 (transport3): start line 02:06:30, slots held 02:10:51, rc=0 kerr=0 02:21:36. Journal
  errors inside the window: 02:06:30-33, 02:07:16, 02:07:37, 02:10:56-59, 02:11:48.
  Attribution caveat (I): readtail and sibling check/sync cells shared the desktop kernel;
  p1a1's own kerr=0 vs journal errors is an accounting discrepancy or sibling attribution.
- RCU WARNING 02:10:56 (`rcu_note_context_switch`, kernel/rcu/tree_plugin.h:332, Comm
  value-wal-tcp): io_uring IOPOLL on nvme-tcp sleeps in `nvme_tcp_poll` (`lock_sock_nested`).
  Host-side poll-path defect, distinct from the read failures; not memory corruption.
- p1b1 started 02:21:36 with the same job (live_poll_queues=1, live_inline_reads=true).

## 4. Stale-size (shrink) hypothesis — retained, SUPERSEDED, NOT PROVEN

Original hypothesis: the WAL backing file was truncated/recreated smaller while its namespace
stayed enabled → reads past the new EOF short-read → sc 0x6.

Verified negatives (searched `tidehunter/src` in the fi8 worktree, excluding tests):
- `set_len` only grows WAL files: `wal/mod.rs:1042` (`extend_to_map_id`), `:1065` (`resize`,
  rounds up to frag_size). The only shrinking `set_len` is `state_snapshot.rs:67`
  (`set_len(last_wal_position)`) — native snapshot-load path with a multi-file-WAL TODO, not
  the distributed owner path.
- No `ftruncate` anywhere in `tidehunter/src`.
- `posix_fallocate` (`distributed/sys/linux.rs:87`) creates unwritten extents, which read as
  zeros on ext4 — preallocation cannot produce short reads or -EIO.
- Seal does not trim: `file_seal.rs:157` `seal_ready_files` → `capture_sealable_file`
  (:175-193) refuses unless `metadata.len() == wal_file_bytes` ("passed live WAL file has
  wrong geometry"); seal = scan + fdatasync + marker.
- Generation trim deletes, not shrinks: `tcp/inventory/generations.rs` `resume_trim:100`,
  `trim_sealed_end:251,502`, `delete_one_file:298-337` (`fs::remove_file`). Unlink under a
  live nvmet fd does not fail reads (inode lives via nvmet's fd); a recreate at the same path
  would make the ns serve the OLD inode silently (no EIO).
- WAL GC unlink worker: `wal/mapper.rs:168-230`; `wal/mod.rs:1185`.
- Punch-hole reads return zeros — cannot cause short reads.
- No ext4/loop0 errors and no nvmet WARN splats in this boot's journal (only WARNING = the
  02:10:56 RCU one) — rules out fs/loop -EIO and the `WARN_ON_ONCE(total_len !=
  transfer_len)` bvec path (`io-cmd-file.c:150-155`).
- Documented design behavior (not a defect by itself): `live_target/reconcile.rs:56-62`
  "A sealed epoch trims its files to the used length"; `verify_live_epoch_sizes`
  (`reconcile.rs:12-53`) refuses files that lost their preallocated size at open.

Verdict: SUPERSEDED by the proven §0 mechanism; no shrink site was ever found, and none is
needed. The enable-time arithmetic (ns->size ≥ 20,615,168 B for the LBA 5031 read) is
consistent with a file that never shrank. Revisit only if a future signature shows sc 0x81
(CAP_EXCEEDED) or silent wrong data (which would point at shrink/replace instead).

## 5. Can the engine's own reads hit the same failure? (LBA 180020 case)

Yes — proven, not hypothetical: readtail r1 LBA 5031 (owner-0 write-core `live_inline_read`)
is the engine path hitting the identical failure, and it poisoned the whole r1 workload
(fail-fast after the write core entered recovery-required: 0 timeouts, 192,979
error/wrong-value outcomes; drain failed "asynchronous read failed before shutdown"; state
persisted across the cell because owner containers persist). The pre-reboot
`Read @ LBA 180020, 18 blocks, Internal Error → EIO in live_inline_read` is the same
signature at a different offset. Geometry caveat (I): LBA 180020 × 4 KiB = 703 MiB > a
256 MiB ns would have produced CAP_EXCEEDED (0x81); the pre-reboot failure printed Internal
Error (0x6), so pre-reboot geometry differed (larger ns, or 512-B LBA making LBA 180020 =
88 MiB, in range). Unresolved; mechanism identical. With §0 confirmed, ANY read straddling a
cold page boundary can fail — engine inline reads at any offset included.

## 6. Bad page state events

This boot: 0 Bad page / BUG / Oops events (verified in journal). The two pre-reboot events
(kworker/16:1H, sui-node-runtime) predate this boot; splat text not in retained artifacts.
Assessment (I): the nvmet short-read path returns EIO cleanly and does not corrupt pages; the
io_uring-IOPOLL/nvme-tcp sleep-in-poll RCU warning is a scheduling/RCU annotation defect, also
not page corruption. A plausible link would require a use-after-free or DMA-to-freed-page
defect in nvmet-tcp/btrfs-loop/zram — no kernel fix cited (open item). Recommend pulling
pre-reboot splats from `/sys/fs/pstore` on the desktop (root) if present.

## 7. Engine-side fix — parent-owned; implementation pointers from my survey

Parent implements bounded read retry in `scratch/Wave3/read-retry`
(`wave3/72-nvmeof-read-retry`, base wave3/64@6dda7055). Verified line numbers in that
worktree:

- Retry site: `LiveIo::progress_with` — `nvmeof/live_io.rs:1438-1638`. Read CQE handling:
  `:1506` (`complete = usize::try_from(result).is_ok_and(|n| n == buffer.len)`),
  `:1507-1533` (error assignment; read EIO → `LiveIoError::Io(from_raw_os_error(5))` at
  :1525-1526; short positive → `UnexpectedEof` at :1527-1531). The `!complete && !write`
  branch is the retry decision point (result == -EIO == -5 for the §0 bug).
- Resubmit needs SQE parameters not currently stored in `Operation` (`live_io.rs:246-256`):
  fd + fixed_file (`FileTarget`, :217, :482-507) and offset (`PlannedRead`, :208-215;
  `Sqe::Read` built at :1168-1174). len = buffer.len. Operation built at :1183-1194.
- Ring resubmit pattern: `submit()` :1199-1207 (`unsafe { self.ring.push(&entries) }`,
  `operations.insert`) + `queued.extend` :1249; `account_submissions` :1361-1408 pops queued
  tokens; Ring/Sqe API: `sys/linux.rs:199` push, :247 queued, :270 next_completion;
  `sys/mod.rs:22` enum Sqe.
- Deadline/drain safety: `Request.deadline`; `DRAIN_TIMEOUT = 30 s` (:26); abort guard
  :1623-1636 aborts if operations remain outstanding past deadline+30 s — check the deadline
  before resubmitting and keep the bound (3) so ops retire well inside it.
- Retry safety invariants (state them in the retry-site comment): retry ONLY a posted READ
  CQE with `result == -EIO` (-5) — the kernel has finished with that buffer. Never retry a
  timeout, cancel, or unknown outcome: a reused buffer could still receive DMA (existing
  invariant at :1086-1088 — "only a request that never reached the ring is retry-safe").
  Never retry `-ECANCELED`, `-ETIME` or `-ENOTCONN` (teardown paths). Requeue the same
  `Operation` with the same buffer under a FRESH user_data token (the reap abort paths at
  :1458-1473 key on the token), do NOT decrement `req.remaining` for the retried op, reset
  `op.submitted`, and keep credit/lent-byte accounting balanced so a retry neither leaks nor
  double-releases a slot. On a full ring (`ring.push` returns false) park the op and retry
  at the next `progress`, or fall to the existing error path with the original EIO — do not
  spin.
- Budget: Main's approved design caps at ≤3 retries per REQUEST (counter on `Request`,
  :257-269); a request can carry several member ops, so confirm whether the cap belongs on
  `Request` (as specified) or per-`Operation`. Reads only — `write` flag = `data.is_some()`
  (covers Write and flush/DataSync); never retry writes or flushes.
- Comment at the retry site must cite: `drivers/nvme/target/io-cmd-file.c`
  `nvmet_file_execute_rw`/`nvmet_file_execute_io` (IOCB_NOWAIT short-read bug, §0) and why
  retry is correct (reads are idempotent; the NOWAIT miss starts readahead/page-cache fill,
  and the resubmit takes the full path).
- Counters: add `read_eio_retries` + `read_eio_exhausted` to `LiveIoStats`
  (`live_io.rs:91-163`, Copy struct) AND to `ReadIoDelta` (:165-200) — reads fold stats out
  through `read_delta`/`fold_read_stats` (:182, :657); bump them in the CQE handler next to
  `self.stats.completions += 1` (:1499); include both in the `read_delta` "any change" test
  (:182-199). Then add them to `counter_fields!` (`live_metrics.rs:147-411`) and the
  prometheus table (`live_prometheus.rs`, pattern :744-750). Run
  `grep -rn "read_operations" tidehunter/src` to catch every struct-literal construction or
  test that pins the field set, so the new fields do not break them.
- Test hooks (cfg(test)): use the EXISTING injections — `completion_results:
  Vec<(request_id, result)>`, consumed one entry per CQE (:1478-1487), and single-shot
  `next_completion_result` (:1486). "EIO once then success" = one `(request, -5)` entry;
  "persistent EIO" = four identical entries (initial + 3 retries). Place the retry decision
  after the test override and after the `errno` block (:1488-1498), gated on `!write`, so
  the write path (including `last_write_errno`) stays byte-for-byte unchanged. Tests go in
  the sibling files `live_io/tests.rs` (1501 lines) + `live_io/test_support.rs`, same helper
  style. Required: (a) one EIO then success → data returned, one retry counted; (b)
  persistent EIO → fails after 3 retries with the existing error class, exhausted counted;
  (c) EIO write → not retried, asserting `last_write_errno` is set and both retry counters
  stay zero.
- All coordinator reads funnel through `progress_with`: lane `tcp/live_read.rs:1130`; inline
  `tcp/live_read/inline.rs:234-288, :852, :1148-1154`; recovery `tcp/live_recovery.rs:448-460`;
  leased-writer progress `tcp/live_client.rs:3277` + `tcp/live_client/resume.rs:900` (writes —
  must not retry). NOTE: the adopt-path reads are filesystem reads
  (`storage.rs:2375-2378`, `:2435-2436` `read_exact_at` on the WAL fd), NOT nvmet ring reads —
  they are unaffected by the §0 bug and no ring retry applies there.
- rustguides (repo rule): cite #7a8936 `rustguides/rust-error-documentation.md:7` — "only
  retrying a limited number of times" — for the bounded-retry cap. The other hits are
  generic; do not dress them up. The no-sleep-on-reactor constraint comes from Main's
  approved design, not from rustguides.

## 8. Upstream kernel patch suggestion (DIFF TEXT ONLY — apply nothing to the host kernel)

Goal: a short positive completion of a NOWAIT-submitted buffered read is retried once without
IOCB_NOWAIT instead of failing the command. Reads are idempotent; the blocking path primes the
page cache. Bounded to one retry per command. Sketch against v6.18 `io-cmd-file.c` (needs the
real tree + upstream review; `no_nowait` must be reset per command, e.g. in
`nvmet_file_parse_io_cmd`):

```diff
--- a/drivers/nvme/target/io-cmd-file.c
+++ b/drivers/nvme/target/io-cmd-file.c
@@ nvmet.h (struct nvmet_req): add to the `f` payload:
+	bool no_nowait;		/* a NOWAIT read completed short; retry blocking */
@@
 static void nvmet_file_io_done(struct kiocb *iocb, long ret)
 {
 	struct nvmet_req *req = container_of(iocb, struct nvmet_req, f.iocb);
 	u16 status = NVME_SC_SUCCESS;
 
 	if (req->f.bvec != req->inline_bvec) {
 		if (likely(req->f.mpool_alloc == false))
 			kfree(req->f.bvec);
 		else
 			mempool_free(req->f.bvec, req->ns->bvec_pool);
 	}
 
-	if (unlikely(ret != req->transfer_len))
+	if (unlikely(ret != req->transfer_len)) {
+		/*
+		 * A buffered read submitted with IOCB_NOWAIT can complete short
+		 * when leading pages are cached but a later page is not:
+		 * filemap_read() returns already_read instead of -EAGAIN. Reads
+		 * are idempotent: re-execute once without IOCB_NOWAIT (the
+		 * blocking path also fills the page cache) before failing.
+		 */
+		if (ret > 0 && !req->f.no_nowait) {
+			req->f.no_nowait = true;
+			nvmet_file_execute_rw(req);
+			return;
+		}
 		status = errno_to_nvme_status(req, ret);
+	}
 	nvmet_req_complete(req, status);
 }
@@
 	if (req->ns->buffered_io) {
-		if (likely(!req->f.mpool_alloc) &&
+		if (likely(!req->f.mpool_alloc) && !req->f.no_nowait &&
 		    (req->ns->file->f_mode & FMODE_NOWAIT) &&
 		    nvmet_file_execute_io(req, IOCB_NOWAIT))
 			return;
 		nvmet_file_submit_buffered_io(req);
 	} else
 		nvmet_file_execute_io(req, 0);
```

Notes: re-entering `nvmet_file_execute_rw` re-allocates `req->f.bvec` (io_done freed it), so
the resubmit is safe; the workqueue hop adds latency only for the rare cold-cache case.
Separate latent defect worth its own patch: `ret == 0` currently completes with
`NVME_SC_SUCCESS` and unfilled buffers (`errno_to_nvme_status` case 0,
`target/core.c:55-56`) — a read entirely at EOF (or a fully cold NOWAIT read) should fail,
not silently succeed. Alternative rejected: changing VFS NOWAIT semantics to always -EAGAIN
(broader blast radius than the target-side fix).

## 9. Open items

1. Probe issuer + `REQ_DRV` setter (§2) — cosmetic; does not change the fix.
2. Pre-reboot LBA 180020 geometry (§5).
3. Bad page ↔ subsystem link (§6); pstore splats not retrieved.
4. p1a1 `kerr=0` vs journal errors in its slot window (§3) — harness accounting or sibling
   attribution.
5. `ret == 0` silent-success defect (§1.6, §8 note) — upstream-reportable with §8.
6. The root-only auditd/stat sampler from the earlier revision is superseded (§4 verdict);
   needed only if a future signature reopens the shrink question.
