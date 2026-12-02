# Design note: whole-fragment transfer for background work (2026-12-01)

Status: proposal. Not implemented. No code, protocol or format change follows
from this note until the owner approves a design.

## 1. Question

Can the coordinator build a full WAL fragment (128 MiB default, 1 GiB in Sui)
in memory and send it to the owner over NVMe-oF in one transfer, in place of
the current per-frame leased writes?

## 2. Answer for the foreground write path: no

| Aspect | Current leased writes | Whole-fragment writes |
|---|---|---|
| Location of an acknowledged write | Owner page cache, written over NVMe-oF before the acknowledgement (`DURABILITY_TIERS.md`, native tier) | Coordinator memory until the fragment is full |
| Coordinator process crash | No acknowledged write is lost (paper §3.1: page cache survives a process crash) | Up to one fragment of acknowledged writes is lost. At about 1.4 MB/s (Sui, 4 checkpoints/s of about 360 KiB) a 1 GiB fragment fills in about 12 minutes [INFERENCE] |
| Synchronous tier | Supported | Not possible: the acknowledgement cannot wait for a full fragment |
| Paper principle (1), §2.3: writes append directly to their long-term position | Kept | Broken: an extra staging copy and delay |
| Reads of recent writes | Index, then owner | A second read path from the coordinator buffer |
| Coordinator memory | Bounded queues (admission 16 MiB, retention 32 MiB, extent 4 MiB) | One fragment per owner stream (5 owners x 1 GiB = 5 GiB) |
| Network | Small continuous frames | 1 GiB bursts (about 1 s at 100 Gb/s) that compete with reads [INFERENCE] |

The write path is not bandwidth-bound for Sui: the measured headroom is three
to four orders of magnitude, and a checkpoint batch costs about 1.04x its
payload in WAL bytes (frames already group many batches). A bounded
group-commit window (frame size and time limits) is the correct tool for
fewer, larger NVMe-oF writes; it exists as frame grouping.

Note: native Tidehunter syncs once per finished fragment (`wal/syncer.rs:72`,
`wal/mapper.rs:478`; Sui `TH_FRAG_SIZE` 1 GiB,
`crates/typed-store/src/tidehunter_util.rs:672-690`). Its kernel-crash loss
window is therefore one fragment. Whole-fragment writes would keep that window
and add a process-crash window that native does not have.

## 3. Where whole-fragment transfer is the correct unit

Background work that moves sealed, immutable data and that no caller waits on.

1. **Replication of sealed fragments to a second owner (replication factor 2).**
   A sealed WAL file of one owner is copied to a second owner. The copy runs
   after the seal, so foreground acknowledgement stays as today.
2. **Backup and archive.** The same copy to an object store or a cold host.
3. **Relocation and retirement.** The design already works per file: a live file
   retires only when it has no lease and no retained reference, and the
   allocator is past it (`ARCHITECTURE.md` §7,
   `storage/{file_seal,file_retirement,retired_files}.rs`). A relocation pass is
   bounded by one owner WAL file end (`remote_db/relocation.rs`).
4. **Recovery and replay.** Replay reads each owner stream in order
   (`hybrid/replay.rs`). Large sequential reads of whole files fit this access
   pattern.

Large sequential transfers have low per-byte cost on NVMe and on the network,
and a background transfer can be rate-limited below foreground traffic.

## 4. Invariants a design must keep

- Only sealed files move. The file identity is partition, fencing generation
  and file; the generation is never inferred from the epoch (`ARCHITECTURE.md`
  §6, §7).
- The receiver verifies every frame CRC and a whole-file digest before it
  reports the copy complete.
- The source file keeps a retention pin until the copy is verified. Retirement
  must not delete a file that a copy still reads.
- Fencing generations and the coordinator lease rules stay unchanged. A copy
  never writes into a live extent.
- The transfer is bounded in bytes in flight and rate, and has lower priority
  than foreground reads and writes.
- This is not the removed "sealed images" design (`ARCHITECTURE.md` §10). The
  unit here is the existing sealed WAL file, unchanged on disk.

## 5. Open questions before an RF2 design

- Failover model. `MODEL.md` states that automatic failover needs repeated
  epochs, recovery contenders, replica promotion and crash-atomic metadata in a
  reviewed specification, and that an unavailable RF1 stream cannot be ignored.
  RF2 copies are useful for durability before failover exists; failover needs
  that specification first.
- Which unsealed suffix is at risk. Between seals, the replica lags by up to one
  fragment. A design must state that loss window per tier.
- Transport. Owner-to-owner over NVMe-oF, or through the coordinator. Each
  option changes who holds credentials and leases.
- Interaction with relocation. A relocated position names the generation that
  now holds its bytes; the replica must follow the same rule.

## 6. Evidence

- Paper: A. Chursin et al., arXiv:2602.01873v2, §2.3 (design principles), §3.1
  (write flow, durability), §4.4 (relocation), §5 (background threads).
- `docs/distributed/ARCHITECTURE.md` §2, §5, §6, §7, §10;
  `docs/distributed/DURABILITY_TIERS.md`; `docs/distributed/MODEL.md`.
- Write-path headroom and frame packing: local research reports of 2026-12-01
  (write path, checkpoint batch shape).
