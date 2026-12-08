# Supervisor brief v5

Update of `../supervisor-brief-v4/`, dated 7 December 2026 (built 8 December 2026;
updated in place 8 December 2026 -- see the change log below). `main.tex` and `main.pdf`
are the source and the final PDF. The earlier briefs are not edited by this build; v4
stays byte-identical.

Sections 1-12 are unchanged from v4 except two items, both superseded by the
2 December 2026 native-visibility decision (`PER-OWNER-VISIBILITY-DESIGN-2026-12-02.md`;
code: `core.rs:789-814` at fi13):

1. The Section 4 "Return" bullet: the call now returns once its own batch's index insert
   and slot outcome are installed, instead of waiting for the contiguous published prefix.
2. The Section 4 "total order" paragraph: version-order visibility for every caller is
   now stated as the `global_prefix` opt-in; under the default native contract, same-key
   order is kept by the dependency gate and cross-key order between concurrent batches is
   batch-insert order.

Sections 13-19 are new and cover the work since 1 December 2026.

## Change log -- 8 December 2026 (v5 update)

Results that landed after the 7 December build. No section or result was removed;
superseded pending statements and the design sketch were replaced (itemised below).
Sections 14-18 were edited where new results supersede pending statements. The 7 December
report copies in
`data/v5-sources/` are kept as snapshots; the final reports were added alongside them, and
the four checks that pinned superseded pending statements were relabeled "(7 Dec
snapshot)" (none deleted).

1. **Section 14 intro + 14.3** -- 14.3 retitled "Parallel publication (implemented at
   fi14 @ `0f1fe79d`)". The five planned structures are marked implemented with fi14
   file:line: `Resolution::Inserting` + claim CAS (`sequencer.rs:25-30,251-286`,
   `publisher_actor.rs:956-958`); tracker cursor + batched backlog wake
   (`publisher_actor.rs:2861-2913,2915,344-346,604,2887`); ArcSwap retained epochs
   (`publisher_actor.rs:299,144-145,921,1781-1789`); retry-window short lock
   (`publisher_actor.rs:291-295,616-625`); harvester in-flight counter
   (`publisher_actor.rs:335,510-520,727-728,2060-2085`). The per-owner recheck-mailbox
   design bullet is marked not implemented as designed. The design-sketch listing was
   replaced with the verbatim `claim()` code from `sequencer.rs:262-286`. The lock-order
   paragraph cites the implemented `publish_one` doc. fi14 citations were re-derived with
   `git grep` pinned to 0f1fe79d; the worktree branch can move under a sibling agent;
   the pinned commit cannot.
2. **fig:paths / fig:slotstate** -- "Planned (A)" -> "Parallel (fi14)"; "Inserting
   (planned)" -> "Inserting (fi14)"; captions updated (the Inserting resolution is in the
   tree at fi14).
3. **Section 15** -- "Expected effect [INFERENCE]" now carries the measured confirmation
   A/B numbers (c4 1.065x, c16 1.218x throughput; below the design estimates, stated as
   such). New paragraph: the slot-reuse race and its lock-free fix (generation-checked
   claim CAS; FINALIZED gating cursor; tracker-only `complete_resolve`; Option 2 rejected).
   "Status (7 December 2026)" -> "Status (8 December 2026)": implemented; both A/B
   sessions complete; the benchmark ship rule holds after the batched-wake fix; PR #262
   opened; fi14 carries `5f1192d5` + `0f1fe79d`; the gate runs with
   `parallel_publication=true`. (Later that day, qualified by item 10: the benchmark A/B
   ship rule holds, but the flag-on unit suites show an open stall defect.)
4. **Section 16** -- retitled "7--8 December 2026"; host-box sources extended.
   - 16.6: "PR #256 update pending its chk" superseded -- PR #256 is final (head
     `1e6139ff`, reworded subject, flake-evidence comment `pull/256#issuecomment-7496831547`,
     fi13-based commit `3b8be6fb`, fi14 carries `24ee66ba`); the regression extent
     (75K -> 13-43K calls/s, p99 335us -> 4.3-5.0ms), root cause (`MAP_POPULATE` on the
     single mapper thread), and the tier-gated mechanism were added
     (`PrefaultFix-report.md`).
   - 16.8: "Budget-0 attribution: unresolved" superseded by the wg-ab2 clean same-session
     three-arm re-run (final calls/s per arm; the reproducible cand20 c8 p999 ~10 ms
     regression, 9,730/10,181 vs 1,742/1,700 us; Main's decision: PR #261 ships with
     defaults unchanged, the spin is not recommended, budget0-vs-default roughly neutral;
     comment `pull/261#issuecomment-7501491325`). The degraded post-reboot data is kept
     as the record of why the re-run was needed (`WriteGrouping-report-final.md`).
   - 16.10: rewritten to the final verdict -- InlineSubmit DO NOT SHIP (960 wrong-value
     outcomes with `errors_total=0` and `failed_writes_total=0`; c16 caller-mode livelock,
     274,178 enters / 4,169 frames = 65.8 enters per frame vs fi13's ~1.25M frames; the
     sealer-token + Client-mutex hold mechanism; unit tests green but load-blind; branch
     `wave3/76-inline-submit` @ `dde27a8ea5` unpushed, no PR, out of fi14). Decision
     recorded: implement the bounded-wait fix only if the GCP campaign shows the 1-caller
     hand-off is a big bottleneck. **Provenance note:** that decision text comes from the
     8 December 2026 assignment (Main); it appears in no report artifact, so the checks
     assert only the verifiable report content ("DO NOT SHIP", "unpushed, no PR").
   - New 16.11: parallel publication A/B -- both sessions (first: three arms stock /
     budget-0 / parallel, 10 invocations, ship rule failed on c1 coordinator CPU +47%;
     the excluded 64 KiB c16 cell and why -- it failed on default-mode-identical stock
     code, 100 outcome-deadline misses after 1.4M puts, December precedent; batched-wake
     fix `e207fc590e` verified at exactly 32 publishes per tracker pass, K = 128/4;
     confirmation A/B ratio table; ack independence; isolation evidence; PR #262; the
     arm-pp-78c build caveat).
   - New 16.12: fi14 composition (`0f1fe79d` = fi13 + `ccc9b290` + `24ee66ba` +
     `265a504d` + `5f1192d5` + `0f1fe79d`) and checks (clippy 4/4; tcp 503, durability
     33, storage 227, wal 52, copy_durable 11 passed; remote_db 620 passed / 1 failed of
     621, the single failure `a_corrupt_member_frame_fails_the_whole_reduced_batch` then
     10/10 isolated on fi14 and 10/10 on fi13; every run used
     `--skip k_inline_reads_share_one_lane_without_the_worker`; sources
     `fi14b-latest.log`, `rep-corrupt.log`, `rep-corrupt.sh`).
5. **Section 18** -- item 1: the MEASURE-PRIORITY queue is drained (InlineSubmit failed
   the ship gate; WriteGrouping budget-0 resolved; ParallelPublish confirmed). Item 2:
   fi14 is cut; the pre-GCP gate is running on the desktop; as of 8 December 2026 Gate A
   holds one partial pair with its verdict pending and every other measurement section
   reads PENDING (its numbers enter this brief only when the report holds final values);
   Main's known-bug notice (~14:3x, recorded in `PreGcpGate-report.md`) tells the gate to
   log fi14 failures carrying the stall signatures as the known batched-wake bug and
   notes Gate A needs a rerun on a fixed binary. The flag-on unit suites show an open
   stall defect with triage tallies TBD (item 10; `ParallelFlagSuites-report.md` partial).
   Items 3 and 5: the KV-store comparison and the GCP RDMA campaign are postponed until
   after the OS switch.
   Item 4: notes the gate runs on the current OS before the switch.
6. **Section 19** -- added the fi14 code citations, the new source copies (with the
   WriteGrouping final report's provenance path), the wg-ab2 / pp-ab2 / pp-ab3 gate dirs,
   and the fi14 check logs.
7. **data/v5-sources/** -- 9 files added (42 total): `ParallelTracker-report.md`,
   `WriteGrouping-report-final.md` (from
   `checkpoint-work/handoff-2026-11-17/local-reports/WriteGrouping-report.md`, 8 December
   2026 02:12), `InlineSubmit-report-final.md`, `PrefaultFix-report.md`,
   `PreGcpGate-report.md`, `ParallelFlagSuites-report.md` (partial; triage TBD),
   `fi14b-latest.log` (= desktop `~/th/logs/fi14b-20261208T113720.log`, read-only scp),
   `rep-corrupt.log`, `rep-corrupt.sh`. `morning-report.md` refreshed in place after
   verifying it is a strict superset (0 lines removed; every existing needle still
   present).
8. **data/check_numbers.py** -- 151 checks added for the 8 December 2026 update (985
   total, 0 failures), including derived arithmetic (ratio->percent conversions, the
   1,400,000 / 43,752 = 32 batching check, 274,178 / 4,169 = 65.8, 1,253,427 / 4,169
   ~ 300x), two count checks (clippy rc=0 lines == 4; rep-corrupt rc=0 lines == 20), and
   the flag-on suite numbers of item 10.
9. **Rebuild** -- 30 pages (was 27), 0 overfull boxes, 7 underfull boxes (cosmetic loose
   lines; the two `fig:slotstate` TikZ note nodes, the host-box last line, and the
   monospace-heavy bullets are the fixed-width/unbreakable-token cases). Pages re-rendered
   at 100 dpi.
10. **Flag-on stall defect (later on 8 December 2026)** -- the partial
    `ParallelFlagSuites-report.md` (10-iteration batched triage tallies TBD) contradicts
    an unqualified
    "implemented and confirmed": with `TH_TEST_PARALLEL_PUBLICATION=1` the ON arm fails
    where the OFF arm passes (`distributed::remote_db` 514 passed / 107 failed vs 620 /
    1; `copy_durable` 3 / 8 vs 11 / 0; failure sets disjoint; durability/tcp/wal and
    clippy clean in both arms), and the report attributes the root cause to a lost
    tracker wake in the batched-wake commit `0f1fe79d` (cold-consumer wakes fire exactly
    once before parking; `DurableCut::wait_through` never wakes the tracker; waiters
    stall to the 60 s/120 s deadlines). Actions taken: copied the report into
    `data/v5-sources/` (42 files) and added 25 checks; softened 14.3, 15,
    16.11 (Outcome), and 18 items 1-2 to "the benchmark A/B ship rule holds (benchmark
    cells); the flag-on unit suites show an open stall defect"; recorded the defect, its
    numbers, the report-attributed root cause, the stall signatures, and the unimplemented
    fix direction in 16.12 and 18 item 2; fixed the 16.12 branch sentence
    (`wave3/fixes-integration14` advanced docs-only to `9d083c72`;
    `wave3/79-parallel-suites` is `f6e48dcb`, PR #266; the fi14b checks are flag-off
    runs).
11. **Rendering and wording fixes (late on 8 December 2026)** -- three `>>` tokens
    rendered as the guillemet ligature `»` (14.1 `Arc<Mutex<()>>` and 14.2
    `ShardedMutex<Row<P>>` pre-existing; 14.3 `recent: Option<Mutex<ReceiptWindow>>`
    new): the final `>` of each is isolated so the pair prints as `>>`; verified with
    `pdftotext` against the code (`tracker.rs:168`, `large_table.rs:166`,
    `publisher_actor.rs:295`). Thirteen `\path{...\_...}` arguments printed a literal
    backslash (xurl is verbatim): unescaped inside `\path{}` only (14.3, 16.10, 16.12);
    `pdftotext` now shows zero stray backslashes. 16.12 triage wording corrected:
    "10x isolated-rerun triage" -> "10-iteration batched triage" (the report says batched
    invocations of the failure set per iteration, not isolated single-test reruns).
    Section 18 item 2 corrected: Gate A holds one partial pair with its verdict pending
    (was "every measurement section reads PENDING"); "fi14's own flag-off checks are
    green" -> "passed, apart from one remote_db test that then passed 10/10 isolated on
    fi14 and fi13"; Main's known-bug notice (~14:3x, recorded in
    `PreGcpGate-report.md`) and the Gate A rerun directive added to 16.12 and 18.
    `PreGcpGate-report.md` re-copied into `data/v5-sources/` after the notice landed
    (all existing needles still pass); `ParallelFlagSuites-report.md` added to the
    section 19 source list; five checks added (985 total, 0 failures). Rebuilt: 30
    pages, 0 overfull, 7 underfull (unchanged).

## New sections

- **13. Single-host versus distributed write path** — what a single-host write does on
  the acknowledgement path (allocate, copy, insert, return) and how the distributed
  engine differs today; measured cost of the single-writer publication pass.
- **14. Data structures and synchronization primitives** — per-structure audit at fi13
  (`scratch/Wave3/fi13` = `wave3/fixes-integration13` @ `0ca3a5d8`): purpose, layout,
  writers/readers, primitive, bounds, class (a)/(b)/(c) per the 2026-12-01 lock
  inventory. Six verbatim listings (condensed comments) plus the planned-design sketch.
  Two TikZ diagrams: `fig:paths` (three-lane write-path comparison) and `fig:slotstate`
  (sequencer slot state machine; Aborted and Unknown edges match the fi13 code:
  `publisher_actor.rs:1845-1854`, `core.rs:891-915`).
- **15. Removing the publication lock: design and status** — ParallelPublish part A
  (approved design; implemented 8 December 2026 — benchmark A/B ship rule holds, PR
  #262; the flag-on unit suites show an open stall defect, 16.12; both A/B sessions in
  16.11) and part B (research only).
- **16. Measurements since v4** — desktop, 7--8 December 2026: #255 NVMe-oF read fix,
  polled transport, the fi8 concurrency ladder, the c1 write breakdown and rejected
  pre-park spin, owner stalls (#259/#260), the prefault regression and tier-gated fix
  (#256, final), owner-memory A/B, write-grouping A/B (wg-ab2 final), generic core and
  KV-cache benchmark (#258/#257), InlineSubmit (not shipped), the parallel publication
  A/B (16.11), and the fi14 composition, flag-off checks, and open flag-on stall defect
  (16.12).
- **17. Comparison with published systems** — ReFlex, i10, blk-switch, ntprof, Scalio,
  LEED, MFlashKV versus the desktop measurement. A class comparison, not a matched
  benchmark; conditions differ in every row; `[derived]` marks arithmetic on published
  values. The blk-switch 118 µs figure is the isolated (unloaded) p99 and its Linux
  baseline is i10-based; the absolute desktop latencies are page-cache hits over
  loopback TCP, not flash media access.
- **18. Plan and status** — the drained measurement queue, the running fi14 pre-GCP gate
  (results pending), the postponed KV-store comparison and GCP RDMA campaign (both after
  the OS change), and the OS change itself.
- **19. Sources** — every code citation, design document, measurement report, gate
  directory, and published-system URL used in sections 13-18.

## Data and checks

- `data/v5-sources/` holds 42 copies of the cited inputs: the overnight report, gate
  REPORT.md files (including the four `ownermem-pw0-pw0` per-arm reports), design and
  handoff documents, four paper excerpts (ReFlex, ntprof, LEED, blk-switch), and the
  8 December 2026 update sources (ParallelTracker / WriteGrouping-final /
  InlineSubmit-final / PrefaultFix / PreGcpGate / ParallelFlagSuites reports, the fi14
  check logs, and `rep-corrupt.sh`) so the checks are self-contained. The 7 December
  report copies are kept as snapshots.
- `data/check_numbers.py` keeps all 681 v4 checks, the 153 v5 checks, and adds 151
  checks for the 8 December 2026 update, asserting every section 13-18 number against
  `data/v5-sources/` plus the derived arithmetic (overhead deltas, percentage changes,
  amortizations, ratio conversions). Result: **985 checks, 0 failures**.
- Rebuild the PDF with `latexmk -pdf -interaction=nonstopmode -halt-on-error main.tex`
  (pdflatex, same engine as v4). Final build: 30 pages, 0 overfull boxes, 7 underfull
  boxes (cosmetic loose lines; the `fig:slotstate` TikZ note nodes, the host-box last
  line, and the monospace-heavy bullets cannot reflow).

## Numbers not sourced (marked pending or left out)

- **"<0.01% disk reads at c16"**: asserted in session context only; no cited artifact
  contains a disk-read count. Section 16.3 marks it **pending**. The residency captures
  show page-cache residency, which is consistent but does not quantify device reads.
- **Dirty-page explanation for the owner-memory result**: the overnight report marks the
  mechanism `[INFERENCE]`; the `ownermem-pw0-pw0` gate directory's per-arm REPORT.md
  copies are in `data/v5-sources/` but hold raw cell data, not an attribution summary,
  so section 16.7 says the explanation remains only partially supported.
- **fi14**: cut (`wave3/fixes-integration14` @ `0f1fe79d`, section 16.12); the pre-GCP
  gate is running: Gate A holds one partial pair with its verdict pending and every other
  measurement section reads PENDING (`PreGcpGate-report.md`; numbers enter the brief only
  when final); Main's known-bug notice (~14:3x) is recorded in the report and Gate A
  needs a rerun on a fixed binary.
- **WriteGrouping budget-0 attribution**: resolved 8 December 2026 by the wg-ab2
  same-session three-arm re-run (section 16.8); the degraded post-reboot rounds are kept
  as the record of why the re-run was needed.
- **InlineSubmit A/B**: ran and failed the ship gate (section 16.10, not shipped). The
  GCP-conditional follow-up decision text comes from the assignment (Main), not a report.
- **ParallelPublish A/B**: complete on the benchmark cells; the ship rule holds after
  the batched-wake fix (sections 15, 16.11, PR #262); the flag-on unit-suite stall
  defect is open (section 16.12).
- **parallel_publication suites with the flag on**: partial data 8 December 2026 -- ON
  arm 107 remote_db + 8 copy_durable failures (OFF arm clean; sets disjoint); root cause
  per the report a lost tracker wake in `0f1fe79d`; 10-iteration batched triage tallies
  TBD and the fix not implemented; recorded as an open defect in 16.12 and 18.
- **Scalio**: abstract-level only; no numbers used.
- **i10 189/206 µs**: the low-load point (§4.2.1), not QD1; stated as such in the table.
- **LEED**: the parsed throughput table is garbled; only prose-stated latencies are used.
- **KVCompare session-context "our" numbers**: not used (that report flags them
  unverified); gate REPORT.md numbers are used instead (for example c16 read p99 275.4
  from ld-2, not the 1.6-2 ms survey band). The ld-2 read-c16 coordinator CPU 635.5 µs
  is anomalous and is not used; the 59.2-61.2 µs write-call range is.
- **Host specificity**: every section 16 number is LOCAL-DESKTOP (CachyOS, kernel
  6.18.38-2-cachyos-lts verified by `uname -r` on 8 December 2026, loopback NVMe-oF over
  TCP, ext4-on-loop-on-btrfs). They will not carry across the planned OS change or to
  GCP; section 16 says so in its host box.

## Rebuild

From this directory:

```bash
latexmk -pdf -interaction=nonstopmode -halt-on-error main.tex
pdfinfo main.pdf
pdftoppm -r 100 -png main.pdf rendered/page
/home/hybr1d/Desktop/PDM/TideHunter/.venv/bin/python -B data/check_numbers.py
sha256sum main.pdf
```

The v4 plot pipeline (`plots/*.py`, mermaid diagrams) is unchanged and was not rerun;
the figures it produced are retained as-is.

## Layout

- `main.tex`: the document. Sections 1-12 as in v4 (two Section 4 items replaced);
  sections 13-19 new.
- `figures/*.pdf`: the 12 v4 figures (unchanged).
- TikZ figures `fig:paths` and `fig:slotstate` are inline in `main.tex` (section 14).
- `data/v5-sources/`: the 42 copied inputs for sections 13-19.
- `data/check_numbers.py`: 985 checks (681 v4 + 153 v5 + 151 update).
- `rendered/page-XX.png`: the final 30 pages at 100 dpi.
- `build-record.json`: build provenance.
