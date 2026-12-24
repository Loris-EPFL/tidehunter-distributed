# Per-owner published prefix: optional read-visibility mode

Status: design note, decided 2026-12-02. **Owner decision:** implement mode `native`
(§10) and make it the default visibility everywhere (engine, local lab, cluster
campaigns, Sui), so distributed TideHunter offers the same properties as single-host
TideHunter. Keep `global_prefix` as an explicit, documented option. Do not implement
`owner_prefix`. Any guarantee beyond single-host TideHunter is an explicit opt-in.
Base for implementation: the publication actor (`scratch/Wave3/optc`,
`write_core/publisher_actor.rs`, `write_core/floor.rs`). The rest of the evidence
is from `scratch/Wave3/wt` at `a0bab152`.

Trees cited:

| Short name | Path |
|---|---|
| `wt` | `scratch/Wave3/wt/tidehunter/src` |
| `act` | `scratch/Wave3/optc/tidehunter/src` |
| `sui` | `scratch/SuiTps/sui-wt` |

Mode names:

* `global_prefix` (default, current contract).
* `owner_prefix` (new, opt-in per deployment).

---

## 0. Summary

| Item | `global_prefix` (keep as default) | `owner_prefix` (new) |
|---|---|---|
| A returned put guarantees | Its batch is inserted, and every batch of every owner with a lower global version is inserted | Its batch is inserted, and every batch of **its owner** with a lower owner version is inserted |
| Reader cut | The global published prefix | The live index (no version clamp) for point and batch reads |
| Concurrent readers may observe | A global version prefix | A union of per-owner prefixes (not a version prefix) |
| Checkpoints, iterators, relocation, durable cut, recovery | Global prefix | Global prefix, unchanged |
| Same-key order | Global version order | Global version order (dependency gate) |
| Cross-key order between concurrent batches | Version order | Batch insert order |
| Measured ack wait, 16 callers | 48 µs per put (31 % of put latency) | ~11 µs `[INFERENCE]` |
| Measured ack wait, 36 callers | 121 µs per put | ~31 µs `[INFERENCE]` |
| One stalled owner frame | Delays every in-flight caller (64 KiB tail p99 206 ms) | Delays only that owner's callers |
| Sui as integrated today | Correct | Crash-atomic and cross-checkpoint ordered; a concurrent live read can see the watermark before a same-batch object (A1) |

`[INFERENCE]` marks values derived from the measured numbers. All other claims
have a file:line citation.

Section 10 verifies native TideHunter's actual visibility unit (the batch
commit), adds a third mode `native` that matches it, and recommends shipping
only `global_prefix` + `native`. `owner_prefix` remains as an analysed
alternative.

---

## 1. Exact semantics

### 1.1 What the current mode gives

The sequencer allocates one global sequence per batch (`wt/distributed/remote_db/write_core/sequencer.rs:112-140`).
The publisher inserts each batch into the hybrid index and then advances one
contiguous prefix (`wt/distributed/remote_db/write_core/publisher.rs:481-495`).
It calls `table.advance_applied` and stores the floor with `Release`
(`publisher.rs:494-495`; cut at `wt/distributed/hybrid/table.rs:1192-1200`).
A caller returns from `wait_readable` only when that prefix covers its batch
(`wt/distributed/remote_db/write_core/core.rs:648-690`; call site
`wt/distributed/remote_db/write_core/write.rs:168-176`).

Live reads sample `table.current()`, which is the published cut
(`wt/distributed/hybrid/loader.rs:719-721`; `wt/distributed/hybrid/table.rs:526-528`;
use sites `wt/distributed/remote_db.rs:2277-2278`, `:2120`, `:2317`).

### 1.2 Guarantee table

| Property | `global_prefix` | `owner_prefix` | Native single host |
|---|---|---|---|
| Read-your-writes (a reader that starts after the ack) | Yes | Yes | Yes |
| Real-time order (A acks before B starts, then B reads) | Yes | Yes | Yes |
| Concurrent readers see a version prefix | Yes | No | No |
| Concurrent readers see a whole batch or none of it | Yes | No (per-key only) | Yes (at batch commit) |
| Same-key versions become visible in version order | Yes | Yes | No (higher position wins) |
| Monotonic reads per client | Yes | Yes (per key) | Yes (per key) |
| Monotonic reads across clients | Yes | Yes (per key) | Yes (per key) |
| One consistent cross-key state per read | Yes | No | No |
| A held checkpoint includes every acked write | Yes | Only after a drain (Section 6.3) | Yes for local acks |
| Ack waits for other owners | Yes | No | Not applicable |

Basis for the native column: `do_write_batch` stages the batch's ops in the
per-cell pending table, then calls `transaction.commit()` and returns
(`wt/db.rs:1020-1033`, `:1092-1116`; one `Transaction` per batch at
`wt/batch.rs:9-18`). Uncommitted pending ops are invisible
(`wt/index/pending_table.rs:7-18`, `:165-194`), and the commit is one `SeqCst`
store (`:201-207`), so a batch becomes readable as a unit at its commit. Native
live `get` then promotes the committed entries (`wt/large_table.rs:744`,
`:875-878`). Native live `get` has no version filter (`wt/large_table.rs:730-790`);
only `get_checkpoint` filters by a frontier (`wt/large_table.rs:862-907`). The
tier doc states the same durability contract
(`docs/distributed/DURABILITY_TIERS.md`, "Decision": the writer copies into the
WAL page cache, updates the index, and completes without an fsync; source: paper
§3.1).

So `owner_prefix` matches native at key granularity but is **weaker** at batch
granularity. `global_prefix` is stronger than native in read order; both are
batch-atomic. Native's visibility unit is the batch commit, not the member
insert.

### 1.3 What `owner_prefix` does not change

* A batch becomes visible only after its owner appended it and the publisher
  inserted it. The durable semantics stay in the owner WAL.
* A dependency-free later batch can already publish while an earlier one is
  unresolved (`wt/distributed/remote_db/write_core/publisher.rs:266-283`,
  `:417-431`). `global_prefix` hides that; `owner_prefix` exposes it.

---

## 2. Batch-to-owner mapping

### 2.1 One batch is one owner

The owner is a function of the batch id, not of the keys:

```
storage.rs:111-119  partition_for_validated(id) = partitions[FNV1a(id.operation) % partitions.len()]
```

`write.rs:394-401` binds that owner to the plan, and the plan is written as one
complete batch frame to that owner. One `put_batch` therefore goes to exactly
one owner. A Sui commit is one operation id (`wt/distributed/sui.rs:1765-1778`),
so one Sui batch also goes to one owner.

A **window** (`submit_many`, `write` with several inputs) can contain batches for
several owners. Each input gets its own version and owner (`write.rs:361-453`).
The window is split into segments only by capacity (`write.rs:531-590`), and the
doc states that an error in a later segment leaves the earlier segments admitted
(`write.rs:283-290`). The window is not atomic today; `owner_prefix` does not
change that.

### 2.2 Consequence for batch atomicity

A batch is inserted by one actor call (`routing.publish` →
`insert_published`, `wt/distributed/hybrid/table.rs:1119-1177`). The unknown is
the **read** side:

* `global_prefix`: the read cut advances only after the whole batch is inserted,
  so a batch is visible all-or-nothing.
* `owner_prefix`: live reads use the index, so a read can observe one member of a
  batch before another. This is weaker than native, which stages the batch and
  publishes it at one transaction commit (`wt/batch.rs:9-18`;
  `wt/db.rs:1020-1033`, `:1092-1093`). Section 10 designs a publication guard that
  restores native parity for a mode that reads the live index.

### 2.3 Cross-owner dependencies

The key index of the dependency registry maps each key to the sequence of the
last writer (`wt/distributed/remote_db/write_core/dependencies.rs:127-147`).
Publication refuses to insert a batch while a predecessor key is unresolved
(`wt/distributed/remote_db/write_core/publisher.rs:304-318`). This gate is
per key and independent of owner. It is what keeps same-key order under
`owner_prefix`.

A predecessor that aborts counts as resolved, so a dependent never waits on a
generation that has no effect.

---

## 3. Index and cuts

### 3.1 Keep one global cut

Keep the global cut for:

| Consumer | Evidence |
|---|---|
| Snapshot and checkpoint pin | `wt/distributed/hybrid/table.rs:550-568` |
| Iterators | `wt/distributed/sui/iter.rs:94-108` |
| Relocation scan | `wt/distributed/remote_db/relocation.rs:4-33` (`Q = last_processed()`) |
| Durable cut and recovery | `wt/distributed/remote_db/durable_cut.rs:24-28`, `:807` |
| Flush and drain | `wt/distributed/remote_db/write_core/control.rs:23-55` |
| `DropCells` barrier | `wt/distributed/remote_db/write_core/drop_cells.rs:34-62` |

`advance_applied` stays a single global call. It also feeds the durable front on
the Synchronous tier (`table.rs:1198-1200`). Do not derive it from an owner
floor: recovery needs a global prefix (`durable_cut.rs:1-34`).

### 3.2 Live point reads in `owner_prefix`

Add `HybridTable::live_cut()`:

```
global_prefix: BatchVersion { epoch, sequence: published_next }
owner_prefix:  BatchVersion { epoch, sequence: u64::MAX }
```

`below(cut)` is `position.batch < cut` (`wt/distributed/hybrid/position.rs:366-371`),
so a maximum sequence admits every inserted entry of the serving epoch. The
sequencer asserts sequences stay below `u64::MAX >> 5`
(`sequencer.rs:119-122`), so the sentinel is never a real version.

Route only `get`, `exists`, `get_many`, and `get_many_live` through `live_cut()`.
Do not route `pin_checkpoint`, `stored_target`, relocation, or drain.

Why a scalar cut cannot express the owner set: a key is not pinned to an owner
(Section 2.1), so a reader cannot look up "the owner of this key" to apply that
owner's floor. The set of visible versions is a union of prefixes, not a prefix.
The index is the only structure that holds it.

### 3.3 Same-key order

Two versions of one key can be assigned to different owners, because routing
hashes the batch id, not the key (Section 2.1). They cannot become visible out of
order:

1. The later batch registers the earlier sequence as a predecessor
   (`dependencies.rs:127-147`).
2. Publication of the later batch waits for the predecessor to resolve
   (`publisher.rs:304-318`).
3. Insert of the predecessor precedes the resolve, and the resolve precedes the
   insert of the dependent.

So the live cut of Section 3.2 cannot return the newer value of a key before the
older one was inserted.

### 3.4 Index memory

Entries above the global cut stay in the in-memory overlay until the prefix
catches up. They are bounded by the sequencer window (`max_pending_batches`),
because admission cannot allocate past it. `owner_prefix` extends the time they
spend there; it does not increase the bound.

---

## 4. DropCells, relocation, write gate, Sui adapter

### 4.1 DropCells and range deletes

A fresh `DropCells` slot holds a global publication barrier. No sequence above
it publishes until the delay, and the barrier is released only when the global
prefix reaches the range (`drop_cells.rs:34-62`;
`wt/distributed/remote_db/write_core/publisher.rs:266-303`, `:433-451`;
`act/write_core/range.rs:37-47`).

Under `owner_prefix`, an owner floor cannot pass a pending range either, because
nothing above the range is inserted. Lower sequences on other owners can still
publish and become visible; they precede the range in version order, so this is
correct. No change is needed.

A point read that samples a cut below a published range can still miss a key the
range cleared. That behaviour exists today and in native; `owner_prefix` does not
widen it.

### 4.2 Relocation

Relocation uses `Q = last_processed()` (min of durable, applied, and held
latches) and never rewrites a target entry above its target
(`wt/distributed/remote_db/relocation.rs:4-33`, `:204-240`). It does not read the
live cut. No change.

The per-cell value LRU rule stays: a refill installs only a position that is
still the key's latest (`wt/large_table.rs:681-693`). With `live_cut` the
"latest" test is still exact.

### 4.3 Sui write gate

A remote commit takes the shared write gate (`wt/distributed/sui.rs:2098-2100`,
`:2116`). Maintenance takes the exclusive gate (`sui.rs:900-907`). The gate is a
mutual-exclusion device, not a visibility device. No change.

### 4.4 Sui adapter expectations

Facts from the Sui fork:

* The checkpoint executor stamps the highest-committed-checkpoint watermark into
  the **same** DbBatch as the outputs, "so it lands atomically with the object
  writes", for "consumers that read the live object set directly (the embedded
  rpc-store restore)" (`sui/crates/sui-core/src/checkpoints/checkpoint_executor/mod.rs:422-429`).
  The stated need is durability: the watermark must not become durable before
  its objects. RocksDB and native TideHunter also apply one batch atomically for
  readers, so neither can show the watermark first. The hybrid index inserts
  members one at a time (`wt/distributed/hybrid/table.rs:1119-1177`); only a
  read cut that excludes the batch (`global_prefix`, or the publication guard in
  Section 10) preserves the native behaviour.
* One batch is one owner (Section 2.1), so the watermark and the objects of one
  checkpoint are appended to one WAL as one unit. This gives crash atomicity. The
  visibility point is a separate mechanism: on native TideHunter the per-batch
  `Transaction` commit gives it (`wt/batch.rs:9-18`; `wt/db.rs:1092-1093`), and a
  `global_prefix` read cut gives it in the distributed engine. A maximum-cut read
  would not; Section 10 adds a publication guard for that mode.
* Commits are serialized in checkpoint order by the pipeline, not by the
  database. `PipelineStages::begin` waits for `(stage, seq - 1)` to finish
  (`sui/crates/sui-core/src/checkpoints/checkpoint_executor/utils.rs:448-464`),
  and `finish_stage!(CommitTransactionOutputs)` runs only after
  `db_batch.write()` returned (`mod.rs:453-470`). So checkpoint N's batch is
  acknowledged before checkpoint N+1's commit begins, and its insert precedes
  that acknowledgement in both modes. Cross-checkpoint visibility order is
  therefore preserved; the `mod.rs:529` note ("code after the last pipeline
  stage") is after all stages and does not reorder commits.
* Sui's live `iter()` walks the live index with no cut
  (`wt/distributed/sui/iter.rs:64-76`). It already sees inserted entries above
  the global prefix, so `owner_prefix` does not change it.
* `Db::checkpoint()` pins the current published cut and does **not** drain
  (`wt/distributed/sui.rs:1843-1851`; `sui/iter.rs:87-108`). `RemoteDatabase::checkpoint()`
  does drain first (`wt/distributed/remote_db/checkpoint_read.rs:25-35`).

Conclusion for Sui: crash atomicity and cross-checkpoint order hold under
`owner_prefix`. The exposure is the same-batch window: a concurrent live read
can observe the committed watermark while a sibling object write of that batch
is not yet inserted (Section 6.1, A1). A multi-key read that resolves an object
before its insert and the watermark after it returns the new watermark with the
old object. Reads at the published cut (checkpoints, `get_many_at_cut`) do not
have this window. The fork builds one such batch per checkpoint. If the Sui
benchmark path writes only these batches, the mode gives Sui little latency
benefit unless the watermark moves out of the batch `[INFERENCE: follows from
the fork code, not measured]`. Keep Sui on `global_prefix` until the A/B shows
otherwise.

---

## 5. Crash consistency and recovery

### 5.1 Unchanged parts

The durable cut is a global prefix, persisted by the durable-cut actor
(`durable_cut.rs:24-34`, `:807`). Recovery keeps an exact prefix of the version
order and drops the suffix above it (`DURABILITY_TIERS.md`, "Native recovery:
durable prefix"). `owner_prefix` does not touch this code.

The Synchronous tier sets `durable = published` after each publication
(`table.rs:1198-1200`), so a returned put is inside the cut. The Native tier
acknowledges the page cache only (`DURABILITY_TIERS.md`, "Decision"), so an
acknowledged batch can be lost.

### 5.2 What a reader can observe before a crash

| Tier | `global_prefix` | `owner_prefix` |
|---|---|---|
| Synchronous | Visible means synced. A crash loses no acked batch. | Same. A per-owner-visible batch is still synced at its owner. |
| Native | A batch can be visible and then lost. The lost set is a suffix of the version order. | Same set, and the same recovery rule. The batch becomes visible earlier, so the window is longer in wall time. |

No new lost set appears:

* A batch that recovery drops is above the recovered prefix.
* Every batch above the recovered prefix is dropped in both modes.
* The recovered state is a version prefix in both modes. It is a state that
  recovery defines, not necessarily a state a live reader observed
  (`owner_prefix` exposes unions of prefixes).

One difference is observable: a client can see version N (owner A) and never see
version N-1 (owner B), then crash. After recovery both are gone, or both are
kept. No resurrection of an older value occurs, because recovery keeps a prefix.

---

## 6. Safety analysis and anomalies

### 6.1 Anomalies allowed by `owner_prefix`

**A1. Same-batch watermark window (concrete).** Batch B (owner A, sequence N)
contains the checkpoint's object writes and its highest-committed-checkpoint
watermark (`sui/crates/sui-core/src/checkpoints/checkpoint_executor/mod.rs:417-430`).
The stated requirement is durability: the watermark must not land before the
objects, so the rpc-store restore never reads a watermark beyond the durable
objects (`mod.rs:422-429`). RocksDB and native TideHunter also apply one batch
atomically for readers (Section 10.1), so a native live read cannot see the
watermark first. The publisher inserts B's members one by one
(`wt/distributed/hybrid/table.rs:1119-1177`), and a live read in
`owner_prefix` resolves at the maximum cut (Section 3.2). Interleaving:

1. `insert_published` inserts B's members in batch order. Sui adds the
   watermark after the outputs (`mod.rs:427-429`), so the watermark is inserted
   last in the usual case.
2. A multi-key read or two successive reads resolves an object key **before
   its member is inserted** and the watermark key **after its member is
   inserted**.
3. The consumer observes `watermark = N` with an object value from checkpoint
   N-1, and treats the watermark as "everything at or below N is durable".

The window exists while B is being inserted. It ends when B's insert completes,
which always precedes the commit's acknowledgement. A reader that starts after
the ack sees B as a whole. `global_prefix` has no such window, because the read
cut excludes B until the whole batch is inserted. A batch that writes the
watermark before the objects widens the window: then even a later single-key
read of an object can miss it while the watermark is visible.

**A2. Dependency inversion across batches.** The application writes an index
entry in batch N and the object in batch N+1. The two keys have no dependency in
the registry, so N+1 can become visible first. A reader sees a dangling index
entry.

**A3. Missing write in a checkpoint.** Sui's `Db::checkpoint()` does not drain
(`sui.rs:1843-1851`). Under `owner_prefix`, a returned put can be absent from the
next held checkpoint, because the checkpoint cut is the global prefix.

**A4. Partial batch visibility (general form).** Any concurrent read can see one
member of a batch before another. A1 is this mechanism applied to Sui's
watermark. Native does not expose this: it stages the whole batch and commits
once (`wt/batch.rs:9-18`; `wt/index/pending_table.rs:7-18`, `:165-207`). A
maximum-cut read does.

### 6.2 What still holds

* No same-key inversion (Section 3.3).
* No monotonicity loss per key.
* Real-time order for a read that starts after the ack (Section 1.2).
* All single-key application invariants.

### 6.3 Mitigations

| Mitigation | Scope | Cost |
|---|---|---|
| Keep `global_prefix` as the default | Every deployment | None |
| Read at the published cut for consumers that need whole-batch visibility | Watermark and index consumers | They see a global prefix, so the read is as strong as today |
| `wait_global` per call, or `WriteBatch::commit_global()` | Index/object pairs issued as separate batches | The current 48/121 µs wait on those batches only |
| Drain before a held checkpoint (Sui can call `drain`) | Sui `Db::checkpoint()` | One drain per checkpoint |
| Keep snapshot and iterator reads global | Already the design | None |
| Optional shared insert gate (Section 8.3) | Live reads that must not see a half-inserted batch | One reader counter per read |
| Put the related keys in one batch | Application | Batch size; does not remove A1 by itself |

The mode is a deployment choice, not a global change. The durable state and the
control region are identical in both modes, so an operator can switch back.

---

## 7. Performance model

Inputs (measured, 2 Dec, 5 owners): `wait_readable` is 48 µs per put at 16
callers (31 % of put latency) and 121 µs at 36 callers. Publication interval
≈ 10 µs (98.9 k sequences/s). One stalled owner frame freezes for 0.2-2.4 s and
delays every in-flight caller; 64 KiB tail p99 is 206 ms.

### 7.1 Wait estimate

In `global_prefix`, the wait is (number of earlier unresolved generations) ×
(publication interval). In `owner_prefix`, only the caller's own owner counts.
With uniform batch-id hashing over O = 5 owners:

| Callers | In flight per owner | Earlier on own owner | Estimated wait | Measured today |
|---|---|---|---|---|
| 16 | 3.2 | ≈1.1 | ≈11 µs | 48 µs |
| 36 | 7.2 | ≈3.1 | ≈31 µs | 121 µs |

The estimate is `[INFERENCE]`. It assumes uniform routing and no hot-key
dependency chains. The actor still inserts serially, so the own prefix advances
at the actor rate (≈178 k publications/s per `local://PubActor.md`) and cannot
beat that floor.

### 7.2 Tail containment

A frozen owner stops sending receipts. The actor keeps publishing other owners,
and their floors keep advancing. Callers whose batch is on the frozen owner still
wait for the full stall (0.2-2.4 s). The other ≈ (O-1)/O of callers complete.
Snapshots, drain, and the durable cut still wait for the global prefix, so
`drain` keeps the 206 ms tail.

### 7.3 Costs

| Cost | Size or effect |
|---|---|
| Per-owner floor | One `AtomicU64` on its own cache line per owner |
| Per-owner order FIFO | One `u64` per in-flight batch per owner, bounded by the sequencer window |
| Actor work | One pop per resolved sequence, plus a bounded scan per owner per pass |
| Read fast path | One extra `Acquire` load of the owner floor; no lock when covered |
| Index inserts | Unchanged order and count |
| Memory of the index overlay | Same bound; entries stay longer above the global cut (Section 3.4) |
| Wakes | The existing 16-shard eventcount, sharded by owner instead of sequence |

---

## 8. Implementation plan (slices on the actor)

Scope note: this plan implements `owner_prefix`. Section 10 replaces the
recommended scope with `global_prefix` + `native`, and drops `owner_prefix`.
The slices below remain valid only if the owner wants the strict per-owner mode.

### 8.1 Slice S1: configuration

| Item | File |
|---|---|
| `VisibilityMode { GlobalPrefix, OwnerPrefix }`, `Default = GlobalPrefix` | `wt/distributed/remote_db.rs` (`RemoteDatabaseConfig`, `:118-127`; the struct uses `deny_unknown_fields`) |
| Validate: owners ≥ 1; no other restriction | `remote_db.rs` open path |
| Log the mode in the open evidence | `remote_db.rs` |

No behaviour change. Existing documents stay valid.

### 8.2 Slice S2: per-owner floors in the actor

| Item | File |
|---|---|
| `OwnerFloors` on `PublishedFloor`: `next: [Line; owners]`, shard = `owner & MASK`, `advance_owner(from, to)`, `wait_owner_until(owner, next, deadline, stop)` | `act/write_core/floor.rs` (extend the type at `:79-255`) |
| Owner field on the slot | `act/write_core/sequencer.rs` (`SlotData`) |
| Per-owner FIFO of allocated sequences, pushed under the owner lock at `owners.reserve(...)` | `act/write_core/write.rs:771-775`, new field on `WriteCore` |
| Pop the FIFO while the head is `Published` or `Aborted`; advance the owner floor | `act/write_core/publisher_actor.rs` (`pass`, after `publish_pass`; the global advance is at `:738-745`) |
| Initialise every owner floor to the recovered `published_next` at open | `act/write_core/core.rs` (next to `:299-333`) |
| Wake only the shard of each advanced owner | `floor.rs` `advance_owner` |

Ordering rule: store the owner floor with `Release` after the batch insert and
before the caller outcome, as the global floor is stored after
`advance_applied` (`publisher.rs:481-495`).

Aborts: `abort_allocation` already carries `owner` and `sequence`
(`act/write_core/publisher_actor.rs:455-462`). The abort makes the slot
`Aborted`, so the FIFO head advances on the next pass.

### 8.3 Slice S3: write acknowledgement

| Item | File |
|---|---|
| `wait_readable(version, owner, deadline, staged)`; dispatch on the mode | `act/write_core/core.rs:775-800` |
| Pass the plan owner on the fresh path; resolve the owner from the receipt on the retry path (add `owner` to `RecentReceipt`) | `act/write_core/write.rs:168-176`, `act/write_core/publisher.rs:369-373` |
| Keep `wait_published_before`, drain, `DropCells`, and flush on the global floor | unchanged |
| Counters: `owner_waits`, `owner_wait_ns`, `owner_floor_lag` | `live_metrics` registration and the `record_wait_readable` site (`core.rs:802-803`) |

Optional for batch-atomic live reads: take a shared insert gate in the read path
and an exclusive one around one batch insert. This costs one reader counter per
read. Do not add it unless the A/B shows the partial-batch window matters.

### 8.4 Slice S4: read path

| Item | File |
|---|---|
| `HybridTable::live_cut()` (Section 3.2) | `wt/distributed/hybrid/table.rs` next to `current()` (`:526-528`) |
| `get`, `get_profiled`, `exists`, `get_many`, `get_many_live` use `live_cut()` | `wt/distributed/remote_db.rs:2277-2320`, `:2114-2121` |
| Keep `pin_checkpoint`, `stored_target`, relocation, control on `current()` | `table.rs:507-568` |
| Sui adapter: no change; it inherits the mode | `wt/distributed/sui.rs` |

### 8.5 Slice S5: opt-in global wait

Add `WriteBatch::commit_global()` (or a `wait_global: bool` on the commit call)
that runs the existing global wait after the owner wait. Files:
`wt/distributed/sui.rs:2088-2131`, `concurrent.rs:977-993`. Use it for the Sui
checkpoint batch if the deployment selects `owner_prefix`.

### 8.6 Tests

| Test | Where | Assertion |
|---|---|---|
| Ack does not wait for another owner | `act/write_core` scenario tests | Pause owner B's frame. A put on A returns. A put on B blocks. |
| Ack waits for its own owner | same | Pause the owner's earlier batch. The later put on that owner blocks. |
| Live read sees beyond the global cut | `wt/distributed/remote_db/tests.rs` | Block the global prefix. `get` sees the later batch. `checkpoint()` at `current()` does not. |
| Negative control | same, `global_prefix` | The same setup hides the later batch. |
| Same-key order across owners | `write_core/scenario_tests.rs` | The later version never resolves before the predecessor publishes. |
| Aborted allocation does not pin the floor | `write_core/scenario_tests.rs` | Abort before READY. The floor advances. |
| Crash tests unchanged | `remote_db/drop_cells_crash_tests.rs`, `open_tests.rs`, model-check tests | Run both mode values. The recovered prefix is identical. |
| Sui checkpoint visibility | `wt/distributed/sui_adapter_tests.rs` | Document A3: with `owner_prefix`, a checkpoint taken without drain can miss a returned put; with `commit_global` it cannot. |

Tests must not pin the current 48 µs numbers. They pin the ordering, not timing.

### 8.7 A/B to decide

Cells: 5 owners, 64 B / 8 KiB / 64 KiB, c = 16 and 36, Native and Synchronous.
Run both modes. Compare:

* put p50 and p99;
* `leased_put_readable_own` vs `_prefix` split;
* `owner_floor_lag` and the `published_next` lag;
* publication rate (the actor must not slow down);
* the Sui replay throughput and the read-check pass count.

Decision rule: adopt `owner_prefix` only when p99 improves by ≥ 20 % and every
same-key and recovery test passes in both modes. Otherwise keep `global_prefix`
and ship only the actor.

---

## 9. Open questions for the owner

1. Do you need the per-owner **prefix** guarantee, or only "my batch is visible
   and same-key order holds"? The second option removes the ack wait entirely
   and is closer to native, but then the floors are diagnostic.
2. Should snapshot and checkpoint callers (Sui `Db::checkpoint`) drain or use
   `commit_global`? Without one of them, a returned put can be absent from the
   next held checkpoint.
3. For Sui, does any consumer read the watermark and then read same-batch
   objects through the live path during the insert (A1)? If yes, keep Sui on
   `global_prefix` or move that consumer to a read at the published cut. The
   mode cannot fix A1 with `commit_global`, because the window is on the reader
   side.
4. Do you want a per-call `wait_global` knob, or is a per-deployment mode
   enough?
5. Which tiers ship the mode? Synchronous has no new loss window; Native adds a
   longer visible-then-lost time window for the same lost set.

Section 10 answers these for the recommended scope.

---

## 10. Native-equivalent mode and recommendations

### 10.1 Claim verification

| Claim | Result | Evidence |
|---|---|---|
| A native write is readable right after its index update | Yes. The batch's index entries become readable at `Transaction::commit`, before `do_write_batch` returns | One `Transaction` per batch: `wt/batch.rs:9-18`. Staging: `wt/db.rs:1020-1033`; commit: `:1092-1093`; return: `:1116`. Readers promote committed entries: `wt/large_table.rs:744`, `:875-878` |
| Concurrent native writes become visible out of WAL-position order | Yes. Each batch commits its own transaction; commits are not ordered by WAL position | `wt/db.rs:1020-1049`, `:1092-1093`; `wt/batch.rs:10` |
| A native batch can be partially visible while it is being applied | **No.** Uncommitted pending ops are skipped; the commit is one `SeqCst` store; a reader promotes the committed entries together. A multi-key read can straddle the commit, but no single key shows half a batch | `wt/index/pending_table.rs:7-18`, `:165-194` (skip pending), `:201-207` (one store); `wt/large_table.rs:744` |
| Same key: the higher WAL position wins regardless of apply order | Yes. A lower position inserted after the latest is stored behind it; the latest stays the higher one | `wt/index/index_table/mod.rs:222-312`; paper `papers/parsed/Tidehunter-2026-v2.md:121` |
| The hybrid `insert_published` follows the same rule | Yes. It goes through `LargeTable::insert` → `IndexTable::checked_insert`; out-of-order same-key insert is safe (stale branch). Only a debug-only flat assertion exists | `wt/distributed/hybrid/table.rs:1144-1164`; `wt/large_table.rs:2396-2412`; `wt/index/index_table/mod.rs:268-312` |
| The dependency registry is needed for monotonic same-key reads | No for monotonicity (the index gives it). Yes for the current design: it keeps conflicting writes in version order and protects the debug invariant. Keep it | `dependencies.rs:127-147`; `publisher.rs:304-318`; `docs/research/supervisor-report-2026-10-29/main.tex:115`, `:129` |
| Sui commits checkpoints concurrently or out of order on native TideHunter | No. The stage watch serializes `CommitTransactionOutputs` for every backend, and the stage ends after `db_batch.write()` returns. The native backend commits through the same synchronous path. Sui does accept separate-batch gaps (the post-processing index batch is its own commit) | `sui/.../checkpoint_executor/utils.rs:448-464`; `mod.rs:453-470`; `mod.rs:681`, `:720-738`; `wt/distributed/sui.rs:2090-2096` |

Consequence for the earlier note: native TideHunter is **batch-atomic for
readers** (`Transaction`), not per-cell. The global cut gives the same unit in
the distributed engine. Any mode that reads the live index needs its own batch
visibility point; otherwise it is weaker than native.

Same-key caveat. The stale branch is safe for the live view, but the debug
assertion at `wt/index/index_table/mod.rs:268-278` requires the newer version to
still be in the `data` overlay when a lower one arrives. The global applied cut
guarantees that: it cannot pass the newer version before the lower one resolves
(`wt/distributed/remote_db/write_core/publisher.rs:417-431`). The dependency
registry makes this order explicit and also protects the frozen-view design
(`docs/research/supervisor-report-2026-10-29/main.tex:115`, `:129`). Keep it.

### 10.2 Definition of mode `native`

* A batch becomes visible as a unit when the actor has inserted its last member.
  In `native` mode, publication and every index resolution share one guard,
  `HybridTable::insert_gate: RwLock<()>`. The actor takes the write guard across
  the member loop of one batch (`insert_published`). A point read takes the read
  guard across the index resolution only (`get_value`), and drops it before any
  owner I/O. `global_prefix` takes neither side; its cut already excludes the
  batch. A pinned checkpoint cut never covers an in-progress batch (the pin
  samples the published floor, which advances only after the insert), so the
  read guard can be skipped for non-live cuts.
* The guard covers every result variant, because the resolution runs either
  fully before or fully after the insert: position, resident LRU value, tombstone
  (not-found), bloom miss, empty-cell miss. A check keyed on a returned position
  is unsound (Section 10.2.1).
* A multi-key read resolves each key independently. An insert can complete
  between two keys, so one key returns the pre-batch state and another the
  post-batch state. Native `multi_get` runs one `Db::get` per key and has the
  same straddle (`wt/large_table.rs:730-790`). Single-key atomicity is the
  property both provide.
* The acknowledgement is the slot outcome. It is installed after the insert, so
  no floor wait is needed.
* Same-key order comes from the dependency registry (Section 10.1).
* Snapshots, iterators, checkpoints, relocation, `DropCells`, the durable cut
  and recovery stay on the global published floor. The floor still advances for
  `drain`, `flush`, and the durable-cut record.
* The `DropCells` barrier is unchanged. A range clear does not call
  `insert_published`; the barrier already orders it.
* The live iterator (`cut: None`) snapshots one cell under the row lock. To make
  it batch-atomic, wrap that per-cell snapshot (`prepare_walk`) in the read
  guard, never the disk walk. Without that change the live iterator keeps its
  current behavior and can see a partial batch.

#### 10.2.1 Why a position-only fence fails

* `LargeTable::insert` passes the value into `LargeTableEntry::insert`
  (`wt/large_table.rs:503-510`), which pushes it into the per-cell value LRU
  inline (`:2415-2419`).
* `get_checkpoint` then serves that LRU value without returning a position when
  the key's as-of position is its latest (`:899-905`).
* A delete member records a tombstone. `get_checkpoint` returns not-found
  without a position when the as-of entry is a `Removed` position (`:889-891`).
* A fence keyed on the resolved position therefore cannot see a cached put or a
  delete. A paused cached put or a paused delete becomes visible mid-batch.
* The guard covers both variants by excluding the insert, not by inspecting the
  result.

#### 10.2.2 Sequence guard (alternative if the write side stalls reads)

The `RwLock` blocks all point reads for the insert duration. If the A/B shows
that cost (large batches, high read rate), use a sequence guard with the same
coverage:

* `inserting: AtomicU64` (`V` or `0`) and `insert_epoch: AtomicU64` (monotone,
  incremented at the start and at the end of one batch insert).
* Reader: (1) `e1 = insert_epoch.load(Acquire)`; (2) if `inserting != 0`,
  resolve at cut `{epoch, sequence: inserting}` and return; (3) else resolve at
  `LIVE`, load `e2 = insert_epoch.load(Acquire)`, and retry unless `e1 == e2`.
* Step 2 excludes the in-progress batch. The LRU guard then fails
  (`entry.get(k) == Some(as_of)` is false because the latest is `V` and `as_of`
  is below it), and a tombstone at `V` is above the cut. All result variants are
  covered.
* It never blocks a reader and returns the pre-batch value, as native's
  `promote_pending` does.
* It requires one in-progress batch at a time. Serialize the index insert in
  `native` mode, or give each inserter pool slot its own pair.

### 10.3 Comparison

| Aspect | `global_prefix` (current) | `owner_prefix` (strict) | `native` (new) |
|---|---|---|---|
| Ack waits for | Every owner below the version | Its owner below the version | Nothing; the slot outcome implies the insert |
| Ack-wait cost at 16 / 36 callers | 48 / 121 µs (measured) | ≈11 / ≈31 µs `[INFERENCE]` | ≈0 beyond publication `[INFERENCE]` |
| Live read cut | Global published floor | Maximum cut | Maximum cut + publication guard |
| Batch atomic for readers | Yes | No | Yes (guard) |
| Same-key order | Version order | Version order | Version order (registry) |
| Cross-key order between concurrent batches | Version order | Per-owner order | Any order (native parity) |
| Stalled owner affects other callers | Yes | No | No |
| Anomalies | None beyond native | A1 (partial batch per key), A2, A3 | A1' (multi-key straddle, native parity), A2, A3 |
| Snapshots / checkpoints / recovery | Global | Global | Global |
| Implementation size | 0 | Medium: per-owner floors, FIFO, shards, wait path | Small: config, one guard, read guard, skip wait |
| Sui correctness today | Yes | No (A1, A4) | Yes with the guard |

`A2`: two batches that the application orders (index then object) can become
visible in either order. `A3`: a returned put can be absent from a checkpoint
pinned before the global floor covers it.

### 10.4 Recommendations

1. **Implement `global_prefix` (default, unchanged) and `native`. Do not
   implement `owner_prefix`.** No consumer needs a per-owner prefix, its batch
   window is weaker than native, and it costs more code than `native` while
   saving less of the ack wait.
2. **Checkpoints and snapshots use the global floor.** No new API. Sui's
   `Db::checkpoint()` should call `drain()` before `pin_checkpoint` (as
   `RemoteDatabase::checkpoint` already does at
   `wt/distributed/remote_db/checkpoint_read.rs:27-35`), or the adapter must
   document that a checkpoint can lag a just-acked native write.
3. **No per-call `wait_global`.** A consumer that needs a cross-batch order can
   call `drain()`. Add the knob only when a consumer appears that cannot drain.
4. **Ship both tiers.** Visibility and durability are orthogonal. Synchronous
   keeps its no-loss acked window; Native keeps the existing acked-but-unsynced
   suffix window (`DURABILITY_TIERS.md`, "Decision").
5. **Serialize the index insert in `native` mode.** `insert_published` takes one
   write guard, so the optional inserter pool cannot insert several batches at
   once. Keep `publish_fanout = 0` for `native`, or give each pool slot its own
   guard or sequence pair.

Expected effect `[INFERENCE]`: the 48 µs (16 callers, 31 % of put latency) and
121 µs (36 callers) floor waits go to 0. The put p50 moves toward the
publication latency (≈130 µs → ≈90 µs at c=16, by the measured 31 % share). The
read path adds one shared acquire per point resolution, and a write insert can
stall those reads for its duration. With the sequence guard the read cost is two
`Acquire` loads and a retry only when an insert overlaps.

### 10.5 Updated implementation plan

| Slice | Work | Files |
|---|---|---|
| N1 | `VisibilityMode { GlobalPrefix, Native }`, default `GlobalPrefix`; `native` serializes the index insert | `wt/distributed/remote_db.rs` (`RemoteDatabaseConfig`) |
| N2 | `HybridTable::insert_gate: RwLock<()>` and `HybridTable::live_cut()`; in `native` mode, `insert_published` takes `write()` across the member loop only | `wt/distributed/hybrid/table.rs` |
| N3 | In `native` mode, `get_value` takes `read()` before `get_checkpoint` and drops it on return, before the owner fetch; the retry resolve in `read_value` re-enters `get_value`; route `get`, `get_profiled`, `exists`, `get_many`, `get_many_live` through `live_cut()`; wrap the live iterator's per-cell `prepare_walk` in `read()` | `wt/distributed/hybrid/table.rs`; `wt/distributed/remote_db.rs` |
| N4 | Skip the floor wait in `native` mode; keep the global wait in `global_prefix`; keep the timing split counters | `act/write_core/core.rs` (`wait_readable`); `act/write_core/write.rs:168-176` |
| N5 | Tests: pause the insert after a cached put member and after a delete member; a read of that key must return the pre-batch state (sequence guard) or wait and then return the whole batch (RwLock); mixed `get_many`; no owner I/O while the read guard is held; higher-position-wins; no cross-owner ack wait; checkpoint-after-ack with drain; crash tests unchanged | `write_core/scenario_tests.rs`, `remote_db/tests.rs`, `remote_db/open_tests.rs`, `sui_adapter_tests.rs` |
| N6 | A/B: `global_prefix` vs `native`, 5 owners, 64 B / 8 KiB / 64 KiB, c = 16 / 36; compare put p50/p99, the `leased_put_readable_*` split, publication rate, Sui replay throughput, and read p99 during large inserts (RwLock stall vs sequence guard) | campaign runner |

Decision rule: adopt `native` when the put p99 improves and the guard tests pass
with the crash tests unchanged in both modes. Keep `global_prefix` available for
deployments that need a version prefix for readers.

Implementation note. The live cut uses `sequence = u64::MAX`. No real version can
reach it (`wt/distributed/remote_db/write_core/sequencer.rs:119-122`), so
`get_value` detects a live read from the cut value and needs no extra parameter.
Lock order is guard → row lock: `insert_published` and `get_value` both take the
gate first. Flush, promotion and relocation take row locks without the gate, so
they cannot form a cycle. Never take the gate while holding a row lock.
