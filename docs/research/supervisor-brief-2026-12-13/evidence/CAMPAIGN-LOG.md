# Fair benchmark campaign log (profile `cloud-fit`)

Plan: `/tmp/LAUNCH-PLAN-289.md` for `eb592a4b`; launch files `/home/hybr1d/th/fl/launch`,
output root `/home/hybr1d/th/fl/out`, launch checkout `scratch/W4/e2a-measurement`
(clean at `eb592a4b`). Cap USD 300, stop starting windows at USD 290.

Placement fallback (FairCloudPrep, only for a GCP capacity/placement refusal,
never for another error): the create must fail before any host exists with
`ZONE_RESOURCE_POOL_EXHAUSTED`/`RESOURCE_EXHAUSTED` or a resource-policy placement
refusal; verify `cleanup_verified: true`, no `bench-*` instance/disk and no
`bench-<run>-placement` policy; copy that window's `state.json` to the archive
directory (it is the lease and cleanup proof), then delete only the live
`state.json` (keep the control log), change only
`arguments.config.max_distance` in its GO (2, then 3) and rerun the same GO.
Spec, package, revision and budget document stay fixed.
Stop at distance 3 or on an unverifiable policy/host. The fallback text says the
emitted GOs pin `max_distance 1`, but the GOs on disk pin 3 and admission at
`9fd37e91` requires exactly 3 (see "Placement fallback" in the resume procedure).

`/home/hybr1d/th/fl/launch2` is a symlink to `/home/hybr1d/th/fl/launch`: the
emitted `launch-order.json`, GO `package_dir` and `budget_document` paths name
`launch2`, while the files live in `launch`. The symlink makes both names the
same tree; no GO content changed for this.

| # | fleet | start (UTC) | end (UTC) | cells done/failed | measured spend USD | cumulative USD | kernel Bad/BUG/Oops/GP | kernel Internal Error | notes |
|---:|---|---|---|---:|---:|---:|---|---:|---|
| 1 (attempt 1, eb592a4b) | fair_cloudfit_mem_1 | 2026-12-11T23:01Z | 2026-12-11T23:01Z | 0/0 (no cell started) | 0.00 | 0.00 | n/a (no host) | n/a | FAILED before any fleet: `_qualify_observer` refused the frozen package matrix, `KeyError: 'cohort'` in `campaign_exporter.context` for `fair_cloudfit_mem_1-q1-read-uniform-s64-c1-o1-r0-7d0e4947a5dbc686cc44`. No instance, disk, output tree, lease, reservation or credentials gate created. Evidence: `/home/hybr1d/th/fl/out/attempt1-precheck-failure/`. Window stopped, not rerun. |
| 1 (attempt 2, 2e2a7995) | fair_cloudfit_mem_1 | 2026-12-11T22:31:19Z | 2026-12-11T22:37Z | 0/67 (phases locate, lease, reservation, fleet create, qualification; no suite cell) | 0.54 | 0.54 | not collected (hosts deleted before suite) | not collected | FAILED in fleet-pair qualification: guest `gcp_qualify_bootstrap._pair` starts `package/runtime/bin/valkey-server` for profile `full`, but the package contained only `runtime/bin/kv-research`. Fleet deleted, lease released, `cleanup_verified: true`, instances/disks/resource policy all gone. Evidence: `/home/hybr1d/th/fl/out/attempt2-qualification-failure/`. Window stopped, not rerun. |
| 1 (attempt 3, 9fd37e91) | fair_cloudfit_mem_1 | 2026-12-11T22:57Z | 2026-12-11T23:06Z | 0/67 (qualification and full image receipt passed; controller refused at startup, ledger entries 0) | 0.84 | 1.38 | not collected (hosts deleted before any case) | not collected | FAILED in the coordinator: `cloud_controller.run_case` line 6187 raised `ValueError: compact fleet requires a compact focused selection` because the fleet has one owner node (`host_count == 1`) while the spec mode is `standard-with-live-nvmeof`, not `focused`. Fleet `bench-a39b2536e4e2400a` deleted, lease released, `cleanup_verified: true`, instances/disks/resource policy gone. Valkey qualification passed: `image-receipt.json` minted. Evidence: `/home/hybr1d/th/fl/out/01-fair_cloudfit_mem_1/` (`campaign-receipt.json` stderr, `results/receipt.json`, empty `campaign-ledger.json`). Window stopped, not rerun. |

## Window 1 failure detail

- Entry point: `python3 experiments/gcp-rdma/run-focused-gcp-campaign.py --go
  /home/hybr1d/th/fl/launch/01-fair_cloudfit_mem_1-go.json` from the launch checkout.
- Sequence: `_admit_package` passed (frozen source == checkout, all package digests
  match the GO), budget gate passed, then `manual_campaign.run` line 2596 called
  `_qualify_observer`, which runs the packaged
  `package/source/experiments/gcp-rdma/qualify_observer_matrix.py` on
  `cloud_campaign.make_matrix(spec)`.
- `make_matrix` dispatches every `fair_*` selection to `fair_campaign.fleet_cells`,
  so the observer qualification validates the fair cell documents themselves.
- Fair cell documents carry `profile`, `backend`, `case_id`, `value_size`,
  `repeat` and the workload fields, but not `cohort`.
  `campaign_exporter.context` (`observability/campaign_exporter.py:250`)
  requires `job["cohort"]`; `campaign_monitor.validate_job` therefore raises
  `KeyError: 'cohort'`.
- The packaged source files are byte-identical to the checkout at `eb592a4b`, so
  this is a defect of the sealed revision, not a package/build mismatch.
- Every fair window (1 to 8) resolves its cells through `fair_campaign.fleet_cells`
  and runs the same qualification, so the same refusal is expected for all 8
  windows until the fair cell document or the qualification path is changed and
  the package is rebuilt.
- Money: no reservation, no lease, no credential gate, no fleet; measured spend 0.00.
  Remaining budget: USD 290.00 of the stop, USD 300.00 of the cap.
- GO `01-fair_cloudfit_mem_1-go.json` was `AUTHORIZED` only for the failed attempt; it was
  set back to `DRAFT` on the Main agent's instruction, and all eight GOs are `DRAFT`.
  No GCP resource exists.

## Window 1 attempt 2 (2e2a7995) failure detail

- Checkout verified clean at `2e2a799588b0221de575b9bc08d1d035d8ac9cc6`; package
  binary `f6c61156f02c73a5615634f8ca24190f16a8122f18df3ad0018e6a5827c727a9`,
  source tree `b60c473c32d11d3d6a6c5456d074b0d5d19f3469f0a4bc3934388793be9b911b`.
  Fresh package root built with `cp -al`; the failed attempt 1 root was deleted.
  Attempt 1 evidence moved to `/home/hybr1d/th/fl/out/attempt1-precheck-failure/`.
- The run passed the observer qualification that failed in attempt 1 (the `cohort`
  fix works), then acquired the lease, reserved the window, created the two-host
  fleet `bench-94cdb81f5adf4ac0` and started the guest fleet-pair qualification.
- Guest failure: `gcp_qualify_bootstrap.py:424` starts
  `package/runtime/bin/valkey-server` when the qualification profile is `full`.
  The package has only `runtime/bin/kv-research`; `build.json` `valkey_rdma` is
  `null`. `FileNotFoundError: [Errno 2] No such file or directory:
  '/mnt/tidehunter/…/package/runtime/bin/valkey-server'`. The guest status is
  `complete: false`; the parent aborted at
  `manual_campaign._wait_status_poll` line 1727.
- Cause: `prepare.py` builds and stages the Valkey artifacts only when the build
  spec lists `valkey_rdma` in `backends` (prepare.py:196-208, cloud_package.py:820).
  The window spec has `backends: ["tidehunter_nvme_rdma"]`, so the package omits
  `valkey-server`/`valkey-cli` while the distributed `full` image qualification
  requires them. Attempt 2's bundle is 36,626,066 B and contains only fdb plus
  kv-research. Attempt 1's package was replaced by the rebuild before it could be
  inspected; its bundle was 36,622,401 B, so by size it carried the same gap, but
  that is an inference, not an inspected fact.
- Teardown: `state.json` `cleanup_verified: true`, `cleanup_errors: []`, `fleet:
  null`; instance list, disk list and resource-policy list hold no `bench-*` entry;
  only the unrelated `default-schedule-1` policy remains. Lease token recorded and
  released. No `cleanup-receipt.json` and no `campaign-receipt.json` exist because
  the run aborted in qualification; the cleanup proof here is `state.json` plus the
  three empty `gcloud` lists.
- Measured spend: host lifetimes from the control log, create start to delete
  finish: host 0 22:32:02-22:36:51 (4.82 min), host 1 22:33:14-22:36:54
  (3.66 min), 8.48 host-minutes at USD 3.287109973 = USD 0.46. Recorded USD 0.54,
  the upper bound that bills both hosts from the first create (22:32:02) to the
  last delete (22:36:56). Cumulative campaign spend USD 0.54. No suite cell ran,
  so there are no kernel, cell or rate artifacts.
- Window 1 budget `spent_usd` stayed `0.0` (the plan's cumulative estimate before
  window 1). GO 01 set back to `DRAFT`; all eight GOs are `DRAFT`.

## Window 1 attempt 3 (9fd37e91) failure detail

- Checkout verified clean at `9fd37e91f9e6f914f89a37acb1defa7fc818fabb`; package
  binary `cef42f27…`, source tree `989fb5e8786e214822f1be693e26a498efdf39766348b33b25b26f4e7f40187c`
  (matches the GO; the head message's `8d0083a8` does not match the package on
  disk). Fresh package root built with `cp -al`; `runtime/bin` holds kv-research,
  valkey-server, valkey-cli, valkey-benchmark. Attempt 2 evidence moved to
  `/home/hybr1d/th/fl/out/attempt2-qualification-failure/`.
- Window 1 budget `spent_usd` set to the measured `0.54`; the gate accepted it
  (window 1's plan floor is `0.0`).
- The observer qualification, package admission, fleet creation, Valkey fleet-pair
  qualification and the full image receipt all passed (`image-receipt.json`
  minted), then the coordinator refused at startup:
  `cloud_controller.run_case` line 6187 raised `ValueError: compact fleet requires
  a compact focused selection`. Cause: `host_count = len(config["fleet"]["nodes"])`
  is 1 for a one-owner fleet (2 hosts = coordinator + 1 owner), and that branch
  admits only `mode == "focused"` selections whose owner hosts equal 1. The fair
  window runs `mode: standard-with-live-nvmeof` with `owner_hosts: 1`, so the
  controller refuses before the first case. `campaign-ledger.json` has 0 entries;
  no cell, rate, CPU or kernel evidence exists.
- Exposure: windows 1 and 2 (`fair_cloudfit_mem_1`, one owner) hit the same branch.
  Windows 3 (2 owners), 4-5 (5 owners) and the native windows do not take the
  `host_count == 1` branch, but they have not been run.
- Teardown: fleet `bench-a39b2536e4e2400a` deleted, `cleanup_verified: true`,
  `cleanup_errors: []`, `fleet: null`; instance, disk and resource-policy lists hold
  no `bench-*` entry; lease released.
- Measured spend: host 0 22:58:27-23:06:09 (7.69 min), host 1 22:59:05-23:06:06
  (7.01 min), 14.71 host-minutes at USD 3.287109973 = USD 0.81. Recorded USD 0.84,
  the upper bound from first create (22:58:27) to last delete (23:06:09).
  Cumulative campaign spend USD 1.38 (attempt 2 USD 0.54 + attempt 3 USD 0.84).
- GO 01 set back to `DRAFT`; all eight GOs are `DRAFT`.

## Resume audit and required procedure (blocked as committed)

Goal: a rerun of a window must skip every cell already completed with valid
evidence, and never pay twice for it. All references are to the launch checkout
`scratch/W4/e2a-measurement` at `9fd37e91`. Steps 1, 2 and 4 are the intended
procedure; step 3 is a verified blocker, so a skip-based resume cannot run until
`admit_window_budget` is relaxed.

1. Identify the completed cells of the failed attempt.
   - Per-case status: `results/progress.json` (last case, `status`,
     `failed_cases`), the per-case receipt `cases/<case_id>/receipt.json` inside
     `results/controller.tar.gz`, and the terminal `campaign-receipt.json`
     stdout (`completed_cases`, `failed_cases`, `skipped_case_ids`).
   - Per-case evidence: `results/cells/<case_id>/...` plus
     `results/case-checkpoints/<case_id>.json` and `.tar.gz`, with SHA-256
     recorded in `result-inventory.json` and the controller inventory.
   - A cell counts as completed only when its receipt says
     `status: "completed"`, its evidence objects are present in the exported
     inventory, and it is not listed in `failed_cases`.
   - `campaign-ledger.json` holds one entry per stage (`('campaign','suite')`);
     it does not identify cells and is not a resume source.

2. Apply the skip set.
   - `skip_case_ids` is a GO argument, not a spec field:
     `run-focused-gcp-campaign.py:40-43` passes
     `go['arguments']['skip_case_ids']`; `manual_campaign.run` re-admits it
     (2532-2536) and injects it into the admitted config (2768-2769);
     `gcp_runtime.py:374-377` forwards it to the controller, which records it
     (`gcp_runtime.py:1089`) and skips those jobs with "case ... skipped:
     completed in an earlier window" (`cloud_controller.py:7572-7579`).
   - Keep `spec`, `revision`, `package_dir`, `budget_document`, `matrix_sha256`
     and the package root fixed. The spec and its matrix stay byte-identical, so
     the matrix digest and the package `spec.json` equality check
     (`manual_campaign.py:2583`) still pass.
   - The new set is the window's existing plan skip set plus the attempt's
     completed IDs, never a replacement.

3. Admission, identity and budget.
   - Ledger identity: `campaign_identity` hashes the spec, mode/suite/owners/
     reservation_hours, revision and package manifest/source
     (`manual_campaign.py:2426-2435`). `skip_case_ids` is not in it, so the
     identity is unchanged. Ledger resume is a no-op for attempts: the wrapper
     passes no `resume` flag (`run-focused-gcp-campaign.py:106-108`), each
     attempt gets a new parent `run_id`, and `should_resume` only short-circuits
     a *passed* suite with `resume=True` (2438-2441). A failed attempt is never
     resumed this way; the skip set is the only cell-level resume mechanism.
   - Budget: the gate prices the unchanged `spec` (`reservation_quote` in
     `admit_campaign_cap`) and the plan's cumulative floor is unchanged, so a
     resume is neither cheaper to admit nor refused for being a resume.
   - BLOCKER, verified offline on `9fd37e91`: `fair_campaign.admit_window_budget`
     (`fair_campaign.py:1516-1524`) requires
     `set(window["skip_case_ids"]) == skips`, exact equality with the reviewed
     plan window's skip set. It is called by
     `run-focused-gcp-campaign.py:41-43` and `manual_campaign.run:2532-2536`
     before any resource exists. Adding one window case ID to the plan set
     returns `ValueError: fair window does not match its reviewed plan`. So as
     committed the harness cannot resume a partially completed fair window; it
     can only rerun from cell 0 with the unchanged original skip set. Required
     fix: accept a superset where every extra ID is one of the window's `cases`
     and carries completion evidence, keeping the same plan spend floor.

4. Merging two attempts of one window.
   - No harness command merges attempts. The merge is offline and keyed by
     `case_id`: skipped IDs take their completed row and evidence from the
     earlier attempt, the rest from the later attempt. Both output trees stay
     immutable; the mapping (window, attempt output path, completed IDs) goes in
     this log.
   - `comparison.csv` for the window is regenerated from the union of per-cell
     evidence. `full-result.json` stays attempt-specific and is not merged.

5. Case-ID stability.
   - `case_id` = group/label + `-rN-` + the first 20 hex of SHA-256 over the job
     document without `case_id` (`cloud_campaign._clone_job:2011-2015`). Any
     job-document change changes every ID: attempt 1 (`eb592a4b`) used
     `...7d0e4947a5dbc686cc44`, attempt 3 (`9fd37e91`, which added `cohort`)
     uses `...afd14ba7927a99c06172`. A resume is valid only on identical job
     documents; after a job-level fix the failed attempt's IDs do not exist in
     the new matrix and the window restarts.

6. Placement fallback. Capacity/placement refusal only, per the rule above. At
   `9fd37e91` three admission layers still require `max_distance == 3` exactly
   (`manual_campaign.py:1195`, `gcp_manual_compute.py:544`,
   `gcp_manual_preflight.py:67`); the GOs pin 3; only `gcp_campaign.py:81`
   accepts 1-3. A 1 -> 2 -> 3 fallback on this revision is refused by
   `_check_config` before any resource and needs the same admission change.

## Status 2026-12-12: resume and fallback under change

Main reports that FairCloudPrep now implements resume admission (`resume_from`
plus an evidence-checked skip superset), an offline `merge_attempts` command,
and reconciles the 1 -> 2 -> 3 placement fallback at all three admission layers
(`manual_campaign.py:1195` and one of `gcp_manual_compute.py:544` /
`gcp_manual_preflight.py:67` changed by #294/#295; the remaining one is being
checked). The procedures above describe `9fd37e91`; replace them with the final
procedures when Main sends the new revision. Hold: no window authorized, no
resource, cumulative measured spend USD 1.38.

## Final resume and placement procedures (PR #296, from FairCloudPrep)

These supersede the `9fd37e91` audit above. Admission code and plan sections 9
and 10 are on the PR branch; apply them only after Main sends the go with the
new revision and package.

RESUME
1. Previous attempt dir `PREV=/home/hybr1d/th/fl/out/<stem>` (controller results
   under `$PREV/results`).
2. Completed IDs: the case receipts whose status is `completed`. Plan skip set:
   the window's `skip_case_ids` in `launch/plan.json`.
3. Edit only the window GO: `arguments.skip_case_ids` = plan skips + completed
   IDs; `arguments.resume_from` = `PREV`. Keep `spec`, package, revision,
   budget document and `max_distance` unchanged. Keep the old attempt tree.
4. Admission accepts exactly that superset, and only when each extra ID is a
   case of this window and `PREV` holds a completed receipt with the same job
   digest, binary Blake2b and package tree; otherwise refused before a lease.
   Budget floor unchanged.
5. Merge:
   `python3 experiments/kv-comparison/cloud_campaign.py merge-attempts
   --attempt "$PREV/results" --attempt "$NEW/results"
   --expected window-cases.json --output <merged>`.
   Expected IDs are the window's `cases` from `plan.json`. Identical duplicates
   are kept once; differing duplicates or missing expected cases are refused;
   one `comparison.csv` results.

PLACEMENT FALLBACK
- Only for `ZONE_RESOURCE_POOL_EXHAUSTED` / `RESOURCE_EXHAUSTED` from
  `instances.create` or a placement-policy refusal, with no host created. Verify
  `cleanup_verified: true`, no run instance/disk/policy, delete the window
  `state.json` (keep the control log), edit only
  `arguments.config.max_distance` to 2 then 3, rerun the same GO. The code
  refuses a recorded state whose policy distance differs, so no stale policy is
  reused. Stop at 3.
- All three admission layers now accept 1/2/3; the emitted GOs pin 1.

Path caveat for step 1/2 on the current tree: at `9fd37e91` the per-case receipt
is inside `results/controller.tar.gz` at `cases/<case_id>/receipt.json`; the
local `results/` tree holds `results/cells/<case_id>/...` and
`results/case-checkpoints/<case_id>.json|.tar.gz`, not
`results/cases/<case_id>/receipt.json`. The evidence check must read the tar
(or the new revision must extract it); confirm on the new revision before the
first resume.

## Resume correction (FairCloudPrep, archive path)

Completed IDs are read from `results/controller.tar.gz` members
`cases/<case_id>/receipt.json` with `status == completed`; a case-checkpoints
file alone is not completion. Before the edit, the failed attempt's `state.json`
must show `cleanup_verified: true` and no lease, and the budget `spent_usd` is
the measured spend. `resume_from` is the previous attempt's own output dir.
Merge extracts both archives to `results-extracted` and runs
`cloud_campaign.py merge-attempts` with `--expected` the window's `.cases` from
`launch/plan.json`, only after the final attempt completes.

## Window 1 attempt 4 (e20b2201, max_distance 1)

Start 2026-12-12T02:2xZ, GO 01 AUTHORIZED, budget `spent_usd` 1.38 (measured
cumulative; window 1 plan floor 0.0), fresh package root from binary
339918e9/tree cd3bfd06, package file tree 1fe0e537.

## Window 1 attempt 4 (e20b2201, max_distance 1) failure detail

- Checkout clean at `e20b2201cdaba61c309397d516f802c2cc510f4b`; package binary
  `339918e9…`, tree `cd3bfd06…` in the GO and manifest, package file tree
  `1fe0e537…`; `runtime/bin` holds kv-research and the three Valkey binaries;
  package root rebuilt with `cp -al`. GO 01 `AUTHORIZED` for this attempt only,
  budget `spent_usd` 1.38 (measured cumulative), `max_distance` 1.
- Passed: observer qualification, package admission, lease/reservation, fleet
  `bench-ee71227722e5475a`, Valkey fleet-pair qualification, full image receipt,
  placement policy record (`placement.json`), controller bootstrap and host setup.
- First causal error: the first cell
  `fair_cloudfit_mem_1-q1-read-uniform-s64-c1-o1-r0-cf6c4e06532c06f8dd0e`
  failed at case preparation before any measurement:
  `InfrastructureError: unexpected infrastructure/API failure:
  KeyError('coordinator_cache_bytes')`. Fair cell documents carry no
  `coordinator_cache_bytes`; the per-case path keys it unconditionally
  (`cloud_controller.py:2440`, `cloud_controller.py:5113`, checked at 7778).
  `results/progress.json` shows `case_index: 0`, `status: "failed"`,
  `total_cases: 68`, `failed_cases: []` (an InfrastructureError propagates).
  No cell completed; ledger entries 0.
- Teardown: fleet deleted, `cleanup_verified: true`, `cleanup_errors: []`,
  `fleet: null`; no `bench-*` instance, disk or resource policy; lease released.
- Measured spend: host 0 01:19:52-01:27:51 (7.97 min), host 1 01:20:48-01:27:56
  (7.12 min), 15.08 host-minutes at USD 3.287109973 = USD 0.83. Recorded USD
  0.88, the upper bound from first create to last delete. Cumulative campaign
  spend USD 2.26 (0.54 + 0.84 + 0.88).
- Evidence archived at `/home/hybr1d/th/fl/out/attempt4-cache-field-failure/`
  (output, control log, credential gate, run log). GO 01 back to `DRAFT`; all
  eight GOs `DRAFT`. No rerun.

## Window 1 attempt 5 live progress (f3439072, package c790e271)

Live source: `gs://mysten-research-bench-artifacts/bench-d723507e3cf64580/results/progress.json`
and `.../results/case-checkpoints/<case_id>{.json,.tar.gz}` (read with the
impersonated guest token; read-only). Cell elapsed is host-0 start to host-0 end
inside the case checkpoint tar.

| # | case | start UTC | end UTC | elapsed | status |
|---:|---|---|---|---:|---|
| 0 | q1-read-uniform-s64-c1-o1 | 02:05:15 | 02:13:32 | 8m16s | completed |
| 1 | q1-read-uniform-s64-c8-o1 | 02:15:01 | 02:18:04 | 3m02s | completed |

## Window 1 attempt 5 (f3439072, package c790e271) budget stop

- Checkout clean at `f343907288bca73d6f73f63795f69469c23d2ed9`; package binary
  `c790e271…`, tree `d1820e14…`, file tree `8b08ce31…`; fresh package root; GO 01
  `AUTHORIZED` for this attempt only, budget `spent_usd` 2.26, `max_distance` 1.
- Passed: observer qualification, package admission, lease/reservation, fleet
  `bench-d723507e3cf64580`, Valkey pair qualification, full image receipt,
  placement record, controller bootstrap and host setup.
- Two cells completed, both Q1 read s64 owner 1:
  - `…q1-read-uniform-s64-c1-o1-r0-9d79176dceec008434fe`: host-0 02:05:15 to
    02:13:32, case span 8m16s, slot 9m46s, completed.
  - `…q1-read-uniform-s64-c8-o1-r0-e1a40d2fe6d22b7a988c`: host-0 02:15:01 to
    02:18:04, case span 3m02s, completed.
  Cell index 2 (`q1-read-zipf99-s64-c1`) was in progress when the run was stopped.
- Stop reason: FairCloudPrep's duration model showed the window cannot finish as
  emitted. The 1800 s case deadline is exceeded by
  `q1-get-many-32-s1024-c1` (index 32, ~2540 s) and
  `q1-get-many-32-s8192-c1` (index 42, ~3048 s), and the window models 5.09 h
  against the 5 h reservation. The fix changes the package, so completed cells
  cannot be resumed. Main ordered the preemption.
- Stop mechanics: SIGINT to the wrapper did not reach its cleanup path (the
  launcher stayed idle in epoll with no state change), so SIGTERM stopped it as
  ordered; the instances and the placement policy were then deleted with
  `gcloud`, and `manual_campaign.recover_cleanup` (same GO config and gcloud
  executor) completed disk/policy verification and lease release:
  `cleanup_verified: true`, `cleanup_errors: []`, lease read returns None.
  Instance list, disk list and resource-policy list have no `bench-*` entry.
- Measured spend: host 0 02:00:08-02:30:00 (29.86 min), host 1
  02:00:42-02:30:00 (29.30 min); upper bound both hosts 29.86 min each =
  0.995 h at USD 3.287109973 = USD 3.27. Cumulative campaign spend USD 5.53
  (0.54 + 0.84 + 0.88 + 3.27).
- Evidence archived at `/home/hybr1d/th/fl/out/attempt5-budget-stop/`: window
  output and control log, credential gate, run log, and `bucket/` with
  `progress.json`, both case-checkpoint JSON/tar pairs and `timings.json`. The
  controller never exported (`results/controller.tar.gz` absent); the completed
  cells' evidence exists only in the checkpoint tars and in GCS under
  `bench-d723507e3cf64580/results/`.
- GO 01 back to `DRAFT`; all eight GOs `DRAFT`. No rerun.

## Window 1 (option D plan 11, revision 60b74315, package 59625bb9)

New paths in force: checkout `/home/hybr1d/th/fc/final11` (clean at
`60b74315425c76e8a8b25cb3415ef1f7ddf37fc6`), package `/home/hybr1d/th/fc/package11`
(binary `59625bb9…`, bundle `6f9373c2…`, manifest `dd339f86…`, source
`953a1d6e…`, tree `c7b357cc…` matching the GOs), launch files
`/home/hybr1d/th/fc/launch11` (5 DRAFT GOs, prepared package roots whose
`spec.json` equals each GO spec), output root `/home/hybr1d/th/fc/out11`.
Plan: 191 cells, 5 windows, USD 215.49 estimated, 225.61 ceiling, fits. Window 1
budget `spent_usd` 5.53 (measured cumulative; plan floor 0.0); `max_distance` 1.

Live source: `gs://mysten-research-bench-artifacts/bench-d33339c4b2fb4c3b/results/`
(fleet run id; parent run `bench-807c606221aa4be0`), read with the impersonated
guest token. Cell elapsed = host-0 start to end inside the checkpoint tar.

| # | case | start UTC | end UTC | elapsed | status |
|---:|---|---|---|---:|---|
| 0 | q1-read-uniform-s64-c1-o1 | 03:22:55.658 | 03:28:34.490 | 338.8s | completed |
| 1 | q1-read-zipf99-s64-c1-o1 | 03:29:31.839 | 03:34:59.296 | 327.5s | completed |
| 2 | q1-put-new-s64-c1-o1 | 03:35:56.771 | 03:41:29.464 | 332.7s | completed |
| 3 | q1-put-new-s64-c1-o1-pack | 03:42:26.847 | 03:47:55.213 | 328.4s | completed |
| 4 | q1-mixed-50-50-s64-c1-o1 | 03:48:52.082 | 03:54:41.894 | 349.8s | completed |
| 5 | q1-get-many-32-s64-c1-o1 | 03:55:39.630 | 04:00:10.860 | 271.2s | completed |
| 6 | q1-read-uniform-s512-c1-o1 | 04:01:00.968 | 04:06:43.793 | 342.8s | completed |
| 7 | q1-read-zipf99-s512-c1-o1 | 04:07:42.039 | 04:13:06.910 | 324.9s | completed |
| 8 | q1-put-new-s512-c1-o1 | 04:14:04.360 | 04:19:41.534 | 337.2s | completed |
| 9 | q1-mixed-50-50-s512-c1-o1 | 04:20:39.952 | 04:26:46.765 | 366.8s | completed |
| 10 | q1-get-many-32-s512-c1-o1 | 04:27:45.622 | 04:32:24.595 | 279.0s | completed |
| 11 | q1-read-uniform-s1024-c1-o1 | 04:33:09.529 | 04:38:42.070 | 332.5s | completed |
| 12 | q1-read-zipf99-s1024-c1 | 04:39:41.382 | 04:44:56.684 | 315.3s | completed |
| 13 | q1-put-new-s1024-c1 | 04:45:55.965 | 04:51:34.223 | 338.3s | completed |
| 14 | q1-put-new-s1024-c1-pack | 04:52:33.204 | 04:58:39.399 | 366.2s | completed |
| 15 | q1-mixed-50-50-s1024-c1 | 04:59:37.724 | 05:05:29.609 | 351.9s | completed |
| 16 | q1-get-many-32-s1024-c1 | 05:06:30.086 | 05:11:08.933 | 278.8s | completed |
| 17 | q1-read-uniform-s8192-c1 | 05:11:55.915 | 05:14:02.441 | 126.5s | completed |
| 18 | q1-read-zipf99-s8192-c1 | 05:14:23.106 | 05:16:25.955 | 122.8s | completed |
| 19 | q1-put-new-s8192-c1 | 05:16:46.537 | 05:19:37.750 | 171.2s | completed |
| 20 | q1-mixed-50-50-s8192-c1 | 05:19:57.800 | 05:22:27.560 | 149.8s | completed |
| 21 | q1-get-many-32-s8192-c1 | 05:22:48.509 | 05:24:10.876 | 82.4s | completed |
| 22 | q2-read-1k-10000 | 05:24:19.287 | 05:28:38.698 | 259.4s | completed |
| 23 | q2-read-1k-50000 | 05:29:39.109 | 05:34:42.312 | 303.2s | completed |
| 24 | q2-read-1k-100000 | 05:36:27.781 | 05:42:28.907 | 361.1s | completed |
| 25 | q2-put-new-64-10000 | 05:45:09.154 | 05:49:24.929 | 255.8s | completed |
| 26 | q2-put-new-64-10000-pack | 05:50:23.094 | 05:54:41.792 | 258.7s | completed |
| 27 | q2-put-new-64-50000 | 05:55:40.645 | 06:00:34.014 | 293.4s | completed |
| 28 | q2-put-new-64-50000-pack | 06:02:14.239 | 06:07:19.879 | 305.6s | completed |
| 29 | q2-put-new-64-100000 | 06:09:02.607 | 06:14:47.411 | 344.8s | completed |
| 30 | q2-put-new-64-100000-pack | 06:17:14.626 | 06:23:09.340 | 354.7s | completed |
| 31 | q5-put-batch32-c1 | 06:25:41.616 | 06:30:14.855 | 273.2s | completed |
| 32 | q5-put-batch32-c4 | 06:31:02.031 | 06:33:14.294 | 132.3s | completed |
| 33 | q5-put-batch32-c8 | 06:34:02.199 | 06:36:05.707 | 123.5s | completed |
| 34 | q5-put-batch32-c16 | 06:36:57.490 | 06:38:47.340 | 109.9s | completed |
| 35 | q5-put-batch256-c1 | 06:39:39.189 | 06:43:56.234 | 257.0s | completed |
| 36 | q5-put-batch256-c4 | 06:44:42.869 | 06:47:02.335 | 139.5s | completed |
| 37 | q5-put-batch256-c8 | 06:47:49.110 | 06:49:58.184 | 129.1s | completed |
| 38 | q5-put-batch256-c16 | 06:50:51.917 | 06:52:46.239 | 114.3s | completed |
| 39 | q6-replay-k1 | 06:53:37.116 | 06:58:26.747 | 289.6s | completed |
| 40 | q6-replay-k2 | 06:58:52.490 | 07:03:32.786 | 280.3s | completed |
| 41 | q6-replay-k4 | 07:03:59.020 | 07:08:52.750 | 293.7s | completed |
| 42 | q6-replay-k8 | 07:09:18.741 | 07:14:03.434 | 284.7s | completed |

## Window 1 outcome (revision 60b74315, package 59625bb9)

All 43 cells completed cleanly; the window failed only in the success export.
`results/progress.json` finished at case_index 42 (q6-replay-k8) at 07:14:28Z
with `failed_cases: []`. The controller then spent from 07:14 to 08:10 in the
unbudgeted success export (`Controller.export` re-summarizes every cell and tars
the whole results tree before one upload) and hit
`InfrastructureError: {"controller_error": null, "export_error":
"DeadlineError('absolute deadline/export reserve reached')", "complete": false}`
(`campaign-receipt.json` exit 1; `results/receipt.json` `status: export_failed`,
115 bytes, no inventory). `controller.tar.gz`, `controller-inventory.json` and
`comparison.csv` were never written. The launcher then failed at
`manual_campaign._terminal_export` (line 2127) with `ValueError: terminal
controller export provenance mismatch`.
- Result objects that do exist, in the bucket under
  `bench-d33339c4b2fb4c3b/results/` and collected locally in the window output:
  618 objects total; `case-checkpoints/` 86 (43 JSON + 43 tar), `cells/` 528,
  plus `matrix.json`, `progress.json`, `startup.json`, `receipt.json`
  (export_failed). No `comparison.csv`, no `full-result.json`.
- Local evidence: `/home/hybr1d/th/fc/out11/01-fair_cloudfit_mem_1/` (results
  6.1 GB, control log, credential gate, run log). The launcher's best-effort
  collect ran before cleanup, so the local tree is the salvage source.
- Teardown: `cleanup_verified: true`, `cleanup_errors: []`, `fleet: null`;
  instance and disk lists empty, resource-policy list only `default-schedule-1`;
  lease read returns None.
- Measured spend: host 0 03:18:04.69-08:12:24.72 (294.33 min), host 1
  03:18:40.72-08:12:27.14 (293.78 min). Upper bound both hosts 294.374 min =
  9.8125 h at USD 3.287109973 = USD 32.26. Cumulative campaign spend USD 37.79
  (5.53 + 32.26). Remaining USD 252.21 to the stop.
- Window 1 is not rerun pending Main/ExportFix; GO 01 back to `DRAFT`, all five
  GOs `DRAFT`.

## Window 1 salvage (ExportFix, branch fix/fair-export-time)

`/home/hybr1d/th/fc/out11/01-fair_cloudfit_mem_1/salvaged-w1` (106 MB, 43/43
cases) is the usable attempt root and is kept in place; it does not conflict
with the window bookkeeping. Content: `cases/<case>/receipt.json` (now carrying
the bound `case_summary` sha256) and `case-summary.json`, `matrix.json` from the
bucket, `comparison.csv`, `attempt.json` (per-case manifest key, archive key,
sha256, payload list), plus `comparison.json`/`comparison.md` from a check run.
No `samples.csv`: the 43 payloads (24.29 GiB) stay in
`gs://mysten-research-bench-artifacts/bench-d33339c4b2fb4c3b/results/case-checkpoints/`
and each is listed in `attempt.json`. Every archive was verified against its
bucket manifest and every member against its recorded size and sha256; 0
consistency problems. `cloud_campaign.report` on it: 43 planned, 39 completed
rows, 0.26 s; `merge-attempts` with the 43 matrix IDs: 43 cases, 0.38 s.
Report `complete=false` because the 4 q6-replay rows carry `replay_memory`
status exploratory while their receipts are completed.

## Salvage cross-check and launch12 preflight (2026-12-12)

Salvaged-w1: 43 cases; every `archive_sha256`/`archive_bytes` in `attempt.json`
matches the local `results/case-checkpoints/<id>.tar.gz` (0 mismatches);
`comparison.csv` has 57 data rows over 43 distinct case IDs (some cells emit
several rows); the four q6-replay rows are `exploratory`, all others
`completed`. Use this tree, not a row count of 43, for RESULTS.md.

launch12 (remaining windows; window 1 in `launch12/executed-window-1`):
- `final12` clean at `b384cbfdeef18a78354d7119dee654cb0eebf415`.
- `package12`: binary `8cd36aff…`, bundle `57367b87…`, manifest `72fe0e16…`,
  tree `95d778fa…` matching GOs 02-05; package roots prepared and their
  `spec.json` equals each GO spec.
- GOs 02-05 `DRAFT`, `max_distance` 1, `image_qualification` null (native GOs
  get it from window 2's `results/startup.json`); `out12` empty.
- Plan: 191 cells, USD 228.59 estimated, 261.85 ceiling, fits.
- Budget: emitted files carry 79.64/127.20/226.86/247.81; the gate floors from
  `plan.json` are 41.85/89.41/189.07/210.02. Rule: set each window's `spent_usd`
  to max(measured cumulative, plan floor); window 2 starts at 41.85 because
  measured 37.79 is below its floor. Holding for Main's go.

Budget files patched by FairCloudPrep and verified on the laptop: window 2
41.85, 3 89.41, 4 189.07, 5 210.02. Window 2 starts at 41.85 = max(measured
37.79, plan floor 41.85); the emitted +estimate values are not used. Native GOs
04/05 will get `config.image_qualification` from
`out12/02-fair_cloudfit_mem_2/results/startup.json` ->
`config.platform.runtime.live_qualification.image_qualification`, with
`qualification_profile: full`, after window 2. Launch from the laptop only,
order 02, 03, 04, 05; window 01 is executed and must not run.

## Window 2 (mem_2, 3 hosts, revision b384cbfd, package 8cd36aff)

Start: GO 02 AUTHORIZED, budget `spent_usd` 41.85 (max(measured 37.79, plan
floor 41.85)), out12/02-fair_cloudfit_mem_2, fleet run
`bench-7e2c18d4f5e04fd6` (parent `bench-8307f5c860e3406c`). 27 cells, 4 h
reservation. Suite started 09:32Z after headroom probes.

| # | case | start UTC | end UTC | elapsed | status |
|---:|---|---|---|---:|---|
| 0 | q1-read-uniform-s64-c1 | 09:33:52.511 | 09:39:25.565 | 333.1s | completed |
| 1 | q1-read-zipf99-s64-c1 | 09:40:41.521 | 09:46:23.052 | 341.5s | completed |
| 2 | q1-put-new-s64-c1 | 09:47:39.176 | 09:53:40.243 | 361.1s | completed |
| 3 | q1-mixed-50-50-s64-c1 | 09:54:56.020 | 10:00:40.285 | 344.3s | completed |
| 4 | q1-get-many-32-s64-c1 | 10:01:57.900 | 10:06:45.559 | 287.7s | completed |
| 5 | q1-read-uniform-s512-c1 | 10:07:41.155 | 10:13:25.239 | 344.1s | completed |
| 6 | q1-read-zipf99-s512-c1 | 10:14:42.079 | 10:20:10.307 | 328.2s | completed |
| 7 | q1-put-new-s512-c1 | 10:21:26.381 | 10:27:24.293 | 357.9s | completed |
| 8 | q1-mixed-50-50-s512-c1 | 10:28:41.418 | 10:34:27.346 | 345.9s | completed |
| 9 | q1-get-many-32-s512-c1 | 10:35:44.383 | 10:40:41.659 | 297.3s | completed |
| 10 | q1-read-uniform-s1024-c1 | 10:41:38.296 | 10:47:22.171 | 343.9s | completed |
| 11 | q1-read-zipf99-s1024-c1 | 10:48:45.034 | 10:54:17.124 | 332.1s | completed |
| 12 | q1-put-new-s1024-c1 | 10:55:35.077 | 11:01:25.698 | 350.6s | completed |
| 13 | q1-mixed-50-50-s1024-c1 | 11:02:44.378 | 11:08:36.808 | 352.4s | completed |
| 14 | q1-get-many-32-s1024-c1 | 11:09:55.791 | 11:14:51.067 | 295.3s | completed |
| 15 | q1-read-uniform-s8192-c1 | 11:15:49.493 | 11:18:20.803 | 151.3s | completed |
| 16 | q1-read-zipf99-s8192-c1 | 11:18:54.041 | 11:21:20.814 | 146.8s | completed |
| 17 | q1-put-new-s8192-c1 | 11:21:52.419 | 11:24:56.727 | 184.3s | completed |
| 18 | q1-mixed-50-50-s8192-c1 | 11:25:28.540 | 11:28:08.284 | 159.7s | completed |
| 19 | q1-get-many-32-s8192-c1 | 11:28:40.758 | 11:30:15.578 | 94.8s | completed |
| 20 | q2-read-1k-10000 | 11:30:28.095 | 11:34:37.236 | 249.1s | completed |
| 21 | q2-read-1k-50000 | 11:35:51.063 | 11:40:46.540 | 295.5s | completed |

Window 2 end 2026-12-12T12:18Z: 27/27 cells completed, 0 failed, exit 0,
`full-result.json` terminal complete, results/receipt.json status completed,
controller.tar.gz and comparison data exported (export fix effective).
Kernel counts not collectible (hosts deleted before journal read); cell
artifacts, thread-cpu and measurement evidence are in the collected
`results/cells/` and `results/case-checkpoints/`. Teardown: cleanup_verified
true, cleanup_errors [], no bench-* instance/disk/policy (only
default-schedule-1), lease released; no cleanup-receipt.json file was written by
the wrapper, the proof is state.json plus the empty gcloud lists.
Measured spend: host 0 09:25:56.21-12:18:19.97 (172.40 min), host 1
09:26:50.99-12:18:13.62 (171.38 min), host 2 09:27:28.92-12:18:16.31
(170.79 min); upper bound 3 x 172.397 min = 8.6198 h at USD 3.287109973 =
USD 28.33. Cumulative USD 66.12. GO 02 back to DRAFT.
Native GOs 04/05 pinned with image_qualification generation 1797067847743047,
object runs/bench-7e2c18d4f5e04fd6/qualification/image-receipt.json, sha256
ee0ae732…, qualification_profile full.

## Window 3 (mem_5, 6 hosts, revision b384cbfd, package 8cd36aff)

Start: GO 03 AUTHORIZED, budget `spent_usd` 89.41 (plan floor above measured
66.12), out12/03-fair_cloudfit_mem_5, fleet `bench-8244fe8b0f894b33` (parent
`bench-db2b03de463f416b`). 29 cells, 5 h reservation. Suite started 12:35Z.

| # | case | start UTC | end UTC | elapsed | status |
|---:|---|---|---|---:|---|
| 0 | q1-read-uniform-s64-c1 | 12:34:45.844 | 12:40:52.587 | 366.7s | completed |
| 1 | q1-read-zipf99-s64-c1 | 12:42:22.847 | 12:48:30.181 | 367.3s | completed |
| 2 | q1-put-new-s64-c1 | 12:49:59.996 | 12:56:27.827 | 387.8s | completed |
| 3 | q1-put-new-s64-c1-pack | 12:57:51.842 | 13:04:35.038 | 403.2s | completed |
| 4 | q1-mixed-50-50-s64-c1 | 13:06:01.165 | 13:12:11.098 | 369.9s | completed |
| 5 | q1-get-many-32-s64-c1 | 13:13:35.493 | 13:18:37.889 | 302.4s | completed |
| 6 | q1-read-uniform-s512-c1 | 13:19:42.097 | 13:25:56.474 | 374.4s | completed |
| 7 | q1-read-zipf99-s512-c1 | 13:27:21.421 | 13:33:40.968 | 379.5s | completed |
| 8 | q1-put-new-s512-c1 | 13:35:05.799 | 13:41:36.965 | 391.2s | completed |
| 9 | q1-mixed-50-50-s512-c1 | 13:43:02.817 | 13:49:29.919 | 387.1s | completed |
| 10 | q1-get-many-32-s512-c1 | 13:50:55.619 | 13:56:12.183 | 316.6s | completed |
| 11 | q1-read-uniform-s1024-c1 | 13:57:17.731 | 14:03:17.139 | 359.4s | completed |
| 12 | q1-read-zipf99-s1024-c1 | 14:04:44.771 | 14:10:46.360 | 361.6s | completed |
| 13 | q1-put-new-s1024-c1 | 14:12:12.784 | 14:18:40.943 | 388.2s | completed |
| 14 | q1-put-new-s1024-c1-pack | 14:20:07.223 | 14:27:02.820 | 415.6s | completed |
| 15 | q1-mixed-50-50-s1024-c1 | 14:28:30.104 | 14:34:50.201 | 380.1s | completed |
| 16 | q1-get-many-32-s1024-c1 | 14:36:18.091 | 14:41:48.895 | 330.8s | completed |
| 17 | q1-read-uniform-s8192-c1 | 14:42:57.326 | 14:45:59.591 | 182.3s | completed |
| 18 | q1-read-zipf99-s8192-c1 | 14:46:42.993 | 14:49:35.448 | 172.5s | completed |
| 19 | q1-put-new-s8192-c1 | 14:50:17.172 | 14:53:55.626 | 218.5s | completed |
| 20 | q1-mixed-50-50-s8192-c1 | 14:54:35.972 | 14:57:46.618 | 190.6s | completed |
| 21 | q1-get-many-32-s8192-c1 | 14:58:27.406 | 15:00:30.206 | 122.8s | completed |
| 22 | q2-read-1k-10000 | 15:00:51.375 | 15:05:33.218 | 281.8s | completed |
| 23 | q2-read-1k-50000 | 15:06:56.910 | 15:12:18.344 | 321.4s | completed |
| 24 | q2-read-1k-100000 | 15:14:50.959 | 15:21:03.350 | 372.4s | completed |
| 25 | q6-replay-k1 | 15:24:58.560 | 15:30:35.195 | 336.6s | completed |
| 26 | q6-replay-k2 | 15:31:34.396 | 15:36:59.746 | 325.4s | completed |
| 27 | q6-replay-k4 | 15:37:51.501 | 15:43:23.326 | 331.8s | completed |
| 28 | q6-replay-k8 | 15:44:16.702 | 15:50:03.959 | 347.3s | completed |

Rows 0-28 were re-read from the exported `case-checkpoints/*.tar.gz`
(`case-host-0-start.json`/`case-host-0-end.json` `utc`), not from
`progress.json`; rows 0-23 match the live table above.

## Window 3 recovery (launcher died at session restart, 15:37Z)

The session restart killed the launcher only; the guest controller kept
running cells 24–28 and exported by itself at 15:53:08Z
(`results/receipt.json` status completed, 1560 B, generation
1797090688319365). `progress.json` at 15:50:57 showed case 28 completed,
`failed_cases: []`, 29/29.

- Reattach: none exists. `run-focused-gcp-campaign.py:77` creates
  `<output>-control-log` with `exist_ok=False` and
  `manual_campaign.run` (`:2628`) creates the output tree with
  `exist_ok=False`, so the same GO cannot be replayed into the existing
  attempt. Repair would need a new output tree, a new run ID and a second
  fleet, so the recovery path below is the supported one.
- Driver `/home/hybr1d/th/fc/recovery/recover-w3.py`, transient unit
  `fair-w3-recover.service` (`systemd-run --user`, started 15:54:19Z,
  log `out12/03-fair_cloudfit_mem_5-recovery.log`). It recovered the bucket
  state with `campaign.StateFile.recover` (latest lifecycle state, not the local
  copy), polled `bench-8244fe8b0f894b33/results/receipt.json` without
  deleting anything, then pinned the export with
  `manual_campaign._terminal_export` (state = the fleet child, so the child
  run ID and source digest are used; both the parent and child prefixes were
  checked: only the child holds results) and saved the three references into
  `children.fleet.terminal_export`. It then called
  `manual_campaign._finish_campaign`, which deletes the fleet first and
  collects afterwards, exactly as the wrapper does for a durable export.
- Terminal export pinned: `receipt.json` 1560 B sha256 9d2b547d…,
  `controller.tar.gz` 21 613 870 B sha256 cc0c6e85…, `controller-inventory.json`
  481 048 B sha256 e1f151cf…, all generations bound. Archive: 2450 members,
  29/29 case receipts `completed`, `comparison.csv` 39 rows over the 29 case
  IDs, `comparison.json`/`comparison.md` present.
- The guest removes its mailbox after exit: `mailbox/<host0>/requests/campaign.json`
  returned 404 at 15:54, so `campaign-receipt.json` (the worker stdout
  response) is not recoverable; the driver records that absence and the
  durable export above is the terminal proof.
- Teardown (recovery control log `out12/03-fair_cloudfit_mem_5/recovery-control-log`):
  6 instances deleted 15:54:32–15:57:01 (`exit_code 0`), disks gone, resource
  policy `bench-8244fe8b0f894b33-placement` deleted 15:57:14, lists hold no
  `bench-*` entry; `cleanup_verified: true`, `cleanup_errors: []`, lease read
  returns None. Ledger entry not marked passed by the dead wrapper; the
  controller receipt and `recovery-receipt.json` are the proofs.
- `state.json` carries `terminal_export`; results collected under
  `out12/03-fair_cloudfit_mem_5/results` (3.7 GB, 59 case-checkpoint files,
  `result-inventory.json` written).
- Kernel Bad page/BUG/Oops/general protection: not collectible, hosts were
  deleted before any journal read (same as window 2); no cell artifact carries
  a dmesg/kernel file. The per-cell `dmesg_error_lines` counter
  (`cloud_controller.py:4077`, pattern `I/O error|reset|timeout`) is 1 at every
  host-0 start and end snapshot, cell 0 through cell 28, so it did not grow
  during the run.
- Measured spend: host 0 created 12:24:42.414, all six deleted by 15:57:01.190;
  upper bound 6 x 3.5385 h = 21.2313 host-hours at USD 3.287109973 =
  **USD 69.79**. Cumulative **USD 135.91**. Remaining to stop USD 154.09.
- GO 03 back to `DRAFT`.

## Window 4 (native, 1 host, revision b384cbfd, package 8cd36aff)

Start: GO 04 AUTHORIZED, budget `spent_usd` 189.07 (plan floor above measured
135.91), out12/04-fair_cloudfit_mem_native, fleet `bench-2b6310b483884dd5`
(parent `bench-af0d72ae654d44b7`), one host, 6 h reservation, host created
16:06:41.767. 92 planned cells, 28 skipped by the reviewed skip set, 64 run.

| # | case | start UTC | end UTC | elapsed |
|---:|---|---|---|---:|
| 0 | q1-read-uniform-s64-c1 | 16:09:15.807 | 16:10:54.314 | 98.5s |
| 1 | q1-read-uniform-s64-c1 | 16:12:06.006 | 16:13:44.244 | 98.2s |
| 2 | q1-read-uniform-s64-c1 | 16:14:55.573 | 16:16:34.178 | 98.6s |
| 3 | q1-read-zipf99-s64-c1 | 16:17:45.682 | 16:19:24.332 | 98.7s |
| 4 | q1-read-zipf99-s64-c1 | 16:20:34.905 | 16:22:12.224 | 97.3s |
| 5 | q1-read-zipf99-s64-c1 | 16:23:22.836 | 16:24:59.718 | 96.9s |
| 6 | q1-put-new-s64-c1 | 16:26:15.471 | 16:27:57.221 | 101.7s |
| 7 | q1-put-new-s64-c1 | 16:29:08.562 | 16:30:50.357 | 101.8s |
| 8 | q1-put-new-s64-c1 | 16:32:01.232 | 16:33:44.303 | 103.1s |
| 9 | q1-mixed-50-50-s64-c1 | 16:34:54.931 | 16:36:36.139 | 101.2s |
| 10 | q1-mixed-50-50-s64-c1 | 16:37:47.512 | 16:39:28.226 | 100.7s |
| 11 | q1-mixed-50-50-s64-c1 | 16:40:39.899 | 16:42:31.170 | 111.3s |
| 12 | q1-get-many-32-s64-c1 | 16:43:42.490 | 16:44:59.110 | 76.6s |
| 13 | q1-get-many-32-s64-c1 | 16:45:50.239 | 16:47:13.143 | 82.9s |
| 14 | q1-get-many-32-s64-c1 | 16:48:04.495 | 16:49:26.085 | 81.6s |
| 15 | q1-read-uniform-s512-c1 | 16:50:17.257 | 16:51:57.273 | 100.0s |
| 16 | q1-read-uniform-s512-c1 | 16:53:08.110 | 16:54:53.350 | 105.2s |
| 17 | q1-read-uniform-s512-c1 | 16:56:03.926 | 16:57:45.276 | 101.3s |
| 18 | q1-read-zipf99-s512-c1 | 16:58:55.754 | 17:00:36.300 | 100.5s |
| 19 | q1-read-zipf99-s512-c1 | 17:01:47.145 | 17:03:31.275 | 104.1s |
| 20 | q1-read-zipf99-s512-c1 | 17:04:41.587 | 17:06:22.389 | 100.8s |
| 21 | q1-put-new-s512-c1 | 17:07:33.387 | 17:09:18.378 | 105.0s |
| 22 | q1-put-new-s512-c1 | 17:10:28.992 | 17:12:12.412 | 103.4s |
| 23 | q1-put-new-s512-c1 | 17:13:23.151 | 17:15:09.490 | 106.3s |
| 24 | q1-mixed-50-50-s512-c1 | 17:16:20.312 | 17:18:07.313 | 107.0s |
| 25 | q1-mixed-50-50-s512-c1 | 17:19:19.263 | 17:21:03.354 | 104.1s |
| 26 | q1-mixed-50-50-s512-c1 | 17:22:14.754 | 17:23:59.341 | 104.6s |
| 27 | q1-get-many-32-s512-c1 | 17:25:10.752 | 17:26:36.227 | 85.5s |
| 28 | q1-get-many-32-s512-c1 | 17:27:27.140 | 17:28:46.343 | 79.2s |
| 29 | q1-get-many-32-s512-c1 | 17:29:37.447 | 17:30:57.323 | 79.9s |
| 30 | q1-read-uniform-s1024-c1 | 17:31:48.501 | 17:33:38.501 | 110.0s |
| 31 | q1-read-uniform-s1024-c1 | 17:34:48.802 | 17:36:33.562 | 104.8s |
| 32 | q1-read-uniform-s1024-c1 | 17:37:43.731 | 17:39:28.546 | 104.8s |
| 33 | q1-read-zipf99-s1024-c1 | 17:40:39.387 | 17:42:23.483 | 104.1s |
| 34 | q1-read-zipf99-s1024-c1 | 17:43:33.665 | 17:45:18.827 | 105.2s |
| 35 | q1-read-zipf99-s1024-c1 | 17:46:29.530 | 17:48:14.471 | 104.9s |
| 36 | q1-put-new-s1024-c1 | 17:49:24.669 | 17:51:13.716 | 109.0s |
| 37 | q1-put-new-s1024-c1 | 17:52:24.071 | 17:54:11.624 | 107.6s |
| 38 | q1-put-new-s1024-c1 | 17:55:21.987 | 17:57:13.012 | 111.0s |
| 39 | q1-mixed-50-50-s1024-c1 | 17:58:22.898 | 18:00:11.653 | 108.8s |
| 40 | q1-mixed-50-50-s1024-c1 | 18:01:22.659 | 18:03:09.530 | 106.9s |
| 41 | q1-mixed-50-50-s1024-c1 | 18:04:21.371 | 18:06:14.673 | 113.3s |
| 42 | q1-get-many-32-s1024-c1 | 18:07:25.466 | 18:08:49.498 | 84.0s |
| 43 | q1-get-many-32-s1024-c1 | 18:09:40.301 | 18:11:03.438 | 83.1s |
| 44 | q1-get-many-32-s1024-c1 | 18:11:53.934 | 18:13:17.472 | 83.5s |
| 45 | q1-read-uniform-s8192-c1 | 18:14:08.051 | 18:14:52.339 | 44.3s |
| 46 | q1-read-uniform-s8192-c1 | 18:15:19.360 | 18:16:03.301 | 43.9s |
| 47 | q1-read-uniform-s8192-c1 | 18:16:30.214 | 18:17:14.279 | 44.1s |
| 48 | q1-read-zipf99-s8192-c1 | 18:17:41.408 | 18:18:24.291 | 42.9s |
| 49 | q1-read-zipf99-s8192-c1 | 18:18:51.269 | 18:19:34.237 | 43.0s |
| 50 | q1-read-zipf99-s8192-c1 | 18:20:01.386 | 18:20:44.236 | 42.9s |
| 51 | q1-put-new-s8192-c1 | 18:21:11.181 | 18:22:09.058 | 57.9s |
| 52 | q1-put-new-s8192-c1 | 18:22:35.479 | 18:23:33.959 | 58.5s |
| 53 | q1-put-new-s8192-c1 | 18:24:00.466 | 18:24:59.028 | 58.6s |
| 54 | q1-mixed-50-50-s8192-c1 | 18:25:25.410 | 18:26:17.611 | 52.2s |
| 55 | q1-mixed-50-50-s8192-c1 | 18:26:44.969 | 18:27:36.615 | 51.6s |
| 56 | q1-mixed-50-50-s8192-c1 | 18:28:04.107 | 18:28:56.732 | 52.6s |
| 57 | q1-get-many-32-s8192-c1 | 18:29:24.209 | 18:29:47.190 | 23.0s |
| 58 | q1-get-many-32-s8192-c1 | 18:29:54.238 | 18:30:17.167 | 22.9s |
| 59 | q1-get-many-32-s8192-c1 | 18:30:24.414 | 18:30:47.204 | 22.8s |
| 60 | q2-read-1k-10000 | 18:30:56.264 | 18:33:53.520 | 177.3s |
| 61 | q2-read-1k-10000 | 18:35:01.001 | 18:37:58.477 | 177.5s |
| 62 | q2-read-1k-10000 | 18:39:06.010 | 18:42:04.539 | 178.5s |
| 63 | q2-read-1k-50000 | 18:43:12.037 | 18:46:53.835 | 221.8s |

Window 4 end 2026-12-12T18:54:44Z: 64/64 run cells completed, 0 failed, 28
skipped by the GO skip set (`skipped_case_ids`, "completed in an earlier
window"), exit 0, wrapper `{"complete": true}`. Controller receipt status
`incomplete` and `_terminal_export` was called with `require_complete=False`
because the window tolerates its reviewed skips
(`continue_on_case_failure`, completed 64 + skipped 28 = planned 92, failed 0);
the export is generation-bound and complete for every run cell. Archive: 64
case receipts `completed`, `comparison.csv` 104 rows over 92 case IDs.
Teardown: instance deleted 18:49:33-18:51:58, resource policy
`bench-2b6310b483884dd5-placement` deleted 18:52:06, instance/disk lists empty,
policies only `default-schedule-1`; `cleanup_verified: true`,
`cleanup_errors: []`, lease read returns None.
Kernel: hosts deleted before any journal read; per-cell `dmesg_error_lines`
(pattern `I/O error|reset|timeout`) constant, no growth across cells.
Measured spend: host 0 16:06:41.767-18:51:57.902 = 2.7545 h at
USD 3.287109973 = **USD 9.05**. Cumulative **USD 144.96**. Remaining to stop
USD 145.04. GO 04 back to `DRAFT`.

## Window 5 (native, 1 host, revision b384cbfd, package 8cd36aff)

Start: GO 05 AUTHORIZED, budget `spent_usd` 210.02 (plan floor above measured
144.96), out12/05-fair_cloudfit_mem_native, fleet `bench-daa8a57224474a03`,
one host created 18:56:53.110, 5 h reservation. 28 planned cells.

Window 5 failed on 2026-12-12T20:09Z. Launcher unit `fair-w05` exited non-zero:
`RuntimeError: coordinator failed; see campaign-receipt.json`
(`manual_campaign.py:2412`, re-raised by `_finish_campaign:2514`).

First causal error, case index 80
`fair_cloudfit_mem_native-q6-replay-k1-o1-native-r0-1879fce8f005d074a575`:
`SafetyError: typed configuration admission failed: configuration preflight
failed (1); see admission.log`. The case `admission.log` in
`results/controller.tar.gz` says:

    kv-research: unknown field `durability`, expected one of `transport`,
    `path`, `evidence`, `owners`, `key_count`, `max_batches_per_partition`,
    `batch_limits`, `coordinator_read_cache_bytes`, `owner_append_occupancy`,
    `index`, `external_remote_config`, `durability_tier`, `visibility`,
    `recovery`, `durable_cut`, `local_geometry`,
    `external_owner_durability_receipts`, `value_cache_size`,
    `relocation_marker`

Cause: the native q6 replay case document carries
`databases[0].options.durability = "page_cache"` (with `durability_tier:
null`). `experiments/kv-comparison/campaign.py:349-351` adds
`durability="page_cache"` plus `native_wal_geometry` to the backend options
when `kind == "native"`; the sealed binary has no `durability` field (it names
`durability_tier`), so typed configuration admission refuses the whole case.
The distributed q6 replay cell of window 3 uses `durability_tier: "native"`
and no `durability` key (window 3 archive, same k1 case), so the native
document is the only producer of that field. Window 4 never ran a q6 replay
cell: all 16 replay cells of the native matrix were in window 5's run set.

Progress at the stop: `results/progress.json` case_index 80, total 92,
`status: failed`, one entry in `failed_cases` (the case above). Controller
receipt `status: incomplete`, no export error, `monitoring_complete: true`.
Archive: 16 case receipts `completed` (q2-put-new-64-{10000,50000,100000},
q2-read-1k-50000 o2/o5, q2-read-1k-100000 o1/o2/o5, q5-put-batch{32,256}-c{1,4,
8,16}), 1 `failed`, 11 run cells not attempted (q6-replay k1 o2/o5 and k2/k4/k8
all owners). 0 measured rows for the failed and unrun cells.

Stop mechanics: the wrapper caught the error, `_suite` still pinned the
terminal export (`_terminal_export`, `require_complete=False`), and
`_finish_campaign` deleted the fleet then collected. Teardown (verifier
`/home/hybr1d/th/fc/recovery/verify-window.py`): instance deleted
20:09:11-20:11:28, policy `bench-daa8a57224474a03-placement` deleted 20:11:37,
instance/disk lists empty, policies only `default-schedule-1`,
`cleanup_verified: true`, `cleanup_errors: []`, lease read returns None.

Measured spend: host 0 18:56:53.110-20:11:28.067 = 1.2430 h at
USD 3.287109973 = **USD 4.09**. Cumulative **USD 149.05**. Remaining to stop
USD 140.95. GO 05 back to `DRAFT`. No rerun; waiting for the parent's decision
on the `durability` field.

### Window 5 partial outcome and plan (2026-12-12, after the failure report)

- 16 cells completed and kept, 1 failed (`q6-replay-k1-o1`), 11 not attempted.
  The native q6 replay matrix is 12 cells (k1/k2/k4/k8 x owners o1/o2/o5); the
  failed k1-o1 cell plus the 11 unrun cells are the whole remainder. No replay
  cell of window 5 produced a measurement row.
- Local collection is complete for the bucket: `result-inventory.json` holds 40
  objects in `out12/05-fair_cloudfit_mem_native/results` (34 case-checkpoint
  files = 16 completed + 1 failed pairs, plus `matrix.json`, `progress.json`,
  `startup.json`, `receipt.json`, `controller.tar.gz`,
  `controller-inventory.json`), 3.4 GB. Native cells write no `results/cells/`
  tree, the same as window 4, so the checkpoint archive is the cell evidence.
- Decision (Main): do not accept the replay cells as missing. A new agent
  `ReplayFix` fixes the `durability` field at the source, adds an offline typed
  admission of every matrix cell through the real `kv-research` binary, defines
  a reviewed remainder window with only the 12 native replay cells, and builds
  `package13`/`launch13`. The 16 completed window-5 cells are kept, not rerun.
  A rebuilt package changes the source tree digest, so
  `fair_campaign.admit_window_budget` (:1655-1666) refuses `resume_from` reuse
  of those 16 receipts; the remainder window therefore carries its own reviewed
  skip set. Holding for Main's go; no window authorized, no resource, cumulative
  measured spend USD 149.05.

## Requalification and native replay remainder (package13, head 344cb8ae)

Paths from ReplayFix-2 (digests re-verified against its report): checkout
`final13` clean at `344cb8ae9e59caec0bbdd08738bfadf797a43537` (source tree
`b8256f4f…`), package `package13` (binary `319bd8df…`, bundle `67fa5bed…`,
manifest `61fa3189…`, source archive `3093edd4…`), launch files `launch13`
(`plan.json` `838b37a9…`, remainder GO `1e4a6478…` before the patch, budget
`17a0c485…`), outputs `out13`. Fix: `cloud_campaign.make_run_config` emits a
`kind: native` document for native replay cells instead of wrapping native
options in a leased `tidehunter_tcp` document. Offline typed admission of all
191 matrix cells through the real `kv-research --validate-config`: package12
binary on the base tree gives 179 pass and exactly the 12 native replay cells
fail (+unknown field `durability`); 344cb8ae with package13 gives 191/191 pass.

### requalify13 (2 hosts, qualification_only, window-1 spec, empty skip set)

Start 21:00Z, GO `requalify13-go.json` AUTHORIZED only for this run, budget
`spent_usd` 149.05 = max(measured 149.05, window-1 plan floor 0.00). Fleet
`bench-78e47287518f48d9`, parent `bench-90189e39053e4f5b`, hosts created
21:00:32.507 and 21:01:10.093. End 21:09Z: `{"complete": true}`,
`qualification_only: true`, phase `qualified`. Full-profile receipt minted:
`runs/bench-78e47287518f48d9/qualification/image-receipt.json`, generation
1797109463375866, sha256 b965c784…, `runtime_sha256` 61fa3189… = package13
manifest (the receipt carries no `qualification_profile` key, the same shape as
window 2's receipt; `gcp_image.admit_image` admits it under the `full` profile).
Teardown: instances deleted 21:05:50-21:08:12, policy deleted 21:08:24,
lists empty, `cleanup_verified: true`, lease released. Spend: 2 hosts
21:00:32.507-21:08:12.199 = 0.2554 host-hours x USD 3.287109973 = **USD 0.84**.
GO back to `DRAFT`.

### Remainder window (12 native q6 replay cells, 1 host)

Start 21:10Z. GO 05 patched from `out13/requalify13/full-result.json`
(`image_qualification` 4-field reference to the requalify receipt,
`qualification_profile: full`), AUTHORIZED only for this run, budget
`spent_usd` 210.02 = max(measured 149.89, window plan floor 210.02), skip set
80 cells (includes the 16 completed window-5 cells). Fleet
`bench-6585b33bf1cb47f5`, parent `bench-9943aabfcc2b4f41`, host created
21:09:57.498. 92 planned, 12 run cells.

Outcome: 0 completed, 1 failed, 11 not attempted. The controller stopped at
the first failed cell (`SafetyError: failed cases exceed max_failed_cases at
fair_cloudfit_mem_native-q6-replay-k1-o1-native-r0-1879fce8f005d074a575`), so
k2/k4/k8 were never reached. The `durability` defect is gone: typed
configuration admission passed (`backend.kind: native`, options `durability`,
`native_wal_geometry`, `value_cache_size`, `key_count`, `path`). New failure,
first causal error, from the case `client.log`:
`kv-research: replay measurement shorter than required minimum; finite keys are
not reused`; the unit exited 1 after 43 s (start 21:12:57.032, exit 21:13:40.236,
7.4 GiB peak). The replay workload is fixed at `repetitions: 4096`,
`minimum_measurement_seconds: 60`, `checkpoint_pipeline_depth: 1`; the
distributed k1 cell carries the same three values and passed only because it
runs slower. Native k1 needs a corrected bound (more repetitions or a
duration-based measurement) in a reviewed follow-up window.
Controller receipt `status: incomplete`, error as above, `monitoring_complete:
false`; 1 case receipt in the archive (`failed`). Teardown: instance deleted
21:14:41-21:17:01, policy deleted 21:17:12, lists empty,
`cleanup_verified: true`, `cleanup_errors: []`, lease read returns None.
Spend: 21:09:57.498-21:17:01.708 = 0.1178 h at USD 3.287109973 = **USD 0.39**.
GO 05 back to `DRAFT`. Awaiting ReplayFix-2's corrected-bound window.

## Campaign final state (2026-12-12T21:20Z)

Measured spend, all attempts, USD 3.287109973 per host-hour, upper bound from
first create to last delete of each fleet:

| Window | Fleet | Cells | Spend USD | Cumulative |
|---|---|---|---|---|
| 1 attempts 1-5 (old revision) | 4 fleets | 2 completed, torn down | 5.53 | 5.53 |
| 1 option D (60b74315) | `bench-d33339c4b2fb4c3b` | 43/43, salvaged | 32.26 | 37.79 |
| 2 (b384cbfd) | `bench-7e2c18d4f5e04fd6` | 27/27 | 28.33 | 66.12 |
| 3 (b384cbfd, recovered) | `bench-8244fe8b0f894b33` | 29/29 | 69.79 | 135.91 |
| 4 native (b384cbfd) | `bench-2b6310b483884dd5` | 64/64 + 28 skips | 9.05 | 144.96 |
| 5 native partial (b384cbfd) | `bench-daa8a57224474a03` | 16/28 + 1 failed | 4.09 | 149.05 |
| requalify13 (344cb8ae) | `bench-78e47287518f48d9` | qualification only | 0.84 | 149.89 |
| remainder13 (344cb8ae) | `bench-6585b33bf1cb47f5` | 0/12 + 1 failed | 0.39 | 150.28 |
| requalify14 (41b87bbe) | `bench-bd5c7ebc5f3444af` | qualification only | 0.83 | 151.11 |
| remainder14 (41b87bbe) | `bench-89d27d13f33b45a4` | 1/12 + 0 case failures | 0.39 | **151.50** |

Measured total **USD 151.50** of the USD 290 stop and USD 300 cap. Windows on
package15 (requalify15 + remainder15) are pending and add to this total.
Delivered: all 99 distributed cells (43 + 27 + 29), 80 of 92 native cells
(64 + 16). Missing: the 12 native q6 replay cells (k1/k2/k4/k8 x o1/o2/o5);
the k1 bound must change before they can run.

Teardown: no `bench-*` instance, no `bench-*` disk and no `bench-*` resource
policy exists in `mysten-research` (only `default-schedule-1`); the lease
registry `lifecycle/active-runs.json` holds no run and the legacy lease object
is absent. Every fleet of the campaign was deleted and its cleanup verified by
its own `state.json` and by this independent check.

## Requalification and native replay remainder, second attempt (package14, head 41b87bbe)

Paths from ReplayFix-2: `final14` clean at
`41b87bbe3da00f542ad237282446d2a250dfe184` (source tree `0937782f…`), package14
(binary `e2fb4f11…`, bundle `d5401f37…`, manifest `1a3742fc…`), launch files
`launch14` (`plan.json` `c5f3b1c8…`, remainder GO `762acb2c…` before the patch,
budget `17a0c485…`, `patch-remainder14.py` `62ba5520…`), outputs `out14`; all
digests re-verified locally. Change: native replay `minimum_measurement_seconds`
is 5 (distributed stays 60), `repetitions` 4096 unchanged; `comparison.csv`
gains `replay_minimum_seconds`, `replay_gate_deviation`.

### requalify14 (2 hosts, qualification_only)

Start 21:45Z, GO AUTHORIZED only for this run, budget `spent_usd` 150.28 =
max(measured 150.28, window-1 floor 0.00). Fleet `bench-bd5c7ebc5f3444af`,
parent `bench-a19b75a2d6574c7c`, hosts created 21:46:02.379 and 21:46:36.755.
End 21:53Z: `{"complete": true}`, receipt
`runs/bench-bd5c7ebc5f3444af/qualification/image-receipt.json` generation
1797112194480981, sha256 cddfac09…, `runtime_sha256` 1a3742fc… = package14
manifest. Teardown: instances deleted 21:51:14-21:53:39, policy 21:53:50,
lists empty, `cleanup_verified: true`, lease released. Spend 2 hosts
21:46:02.379-21:53:39.097 = 0.2537 host-hours x USD 3.287109973 =
**USD 0.83**. GO back to `DRAFT`.

### Remainder window (12 native q6 replay cells)

`patch-remainder14.py` accepted the receipt (its guard checks DRAFT, receipt
sha256, `runtime_sha256` == package14 manifest, image identity, schema 1, full
profile, two evidence objects) and wrote the 4-field reference. GO
AUTHORIZED only for this run, budget `spent_usd` 210.02 = max(measured 151.11,
window floor 210.02), skip set 80. Fleet `bench-89d27d13f33b45a4`, parent
`bench-e4118c721e8c4a28`, host created 21:55:09.126.

Outcome: 1 completed, 0 case failures, 11 not attempted. The measurement
itself is correct and is the first native replay measurement of the campaign:
`q6-replay-k1-o1-native-r0-685dac472de342ee8229` completed with 4096
checkpoints in **19.53 s** (core `result/summary.json`
`phase_counts.profile.measurement_elapsed_seconds`; counts 4096 checkpoints,
2 076 672 store_gets, 2 678 784 put_members, 122 880 write_calls, 184 320
transactions, 475 136 overlay_demands = 4096 x the per-repetition constants),
scope `archive-derivable node KV subset, node databases: perpetual`.

The window then failed in the cloud summary admission, not in the workload:
`InfrastructureError: monitoring failed; refusing the next benchmark case`
(`observability/receipt.json`, event `case_summary` twice, then
`ValueError: cloud replay requires exactly the perpetual node database`). Cause:
`cloud_campaign.runtime_options` (`cloud_campaign.py:279-284`) reads
`config["backend"]["options"]["databases"][0]["options"]` for every replay
document; the native document now carries flat options (`kind: native` with
`durability`, `key_count`, `path`, `native_wal_geometry`,
`value_cache_size`), so the summary reader raises. The core scope string and
all per-repetition counts already match the checks that follow it, so only that
shape assumption blocks the cell. Teardown: instance deleted 21:59:52-22:02:19,
policy deleted 22:02:30, lists empty, `cleanup_verified: true`,
`cleanup_errors: []`, lease read returns None. Spend 21:55:09.126-22:02:19.871 =
0.1197 h at USD 3.287109973 = **USD 0.39**. GO 05 back to `DRAFT`.
Cumulative measured spend **USD 151.50**.

### Authorization reset (2026-12-12T22:10Z)

Every GO consumed by a window was set back to DRAFT, verified by reading each
file: `launch13/requalify13-go.json`, `launch13/05-fair_cloudfit_mem_native-go.json`,
`launch14/requalify14-go.json`, `launch14/05-fair_cloudfit_mem_native-go.json`
(all `DRAFT`). No window is authorized; no resource exists.

## Native replay completion (package15, head 6afd0194)

Paths: `final15` at `6afd0194` (tree `63e0754e…`), package15 manifest `6f027f57…`,
binary `84b14ed5…`, launch files `launch15` (remainder GO `9d96e80e…` before the
patch, budget `17a0c485…`, `patch-remainder15.py` `2622bef2…`), outputs `out15`.
Change: `cloud_campaign.runtime_options` and the post-case admission read the
flat native replay options; 12/12 real-data post-case checks pass; 191/191 typed
admission on the shipped binary. Note for the record: `launch15/launch-order.json`
hashes `4509247b…` on this host, not the `11a04c72…` in ReplayFix-2's follow-up
verification; nothing consumes that file, and every consumed GO, spec, budget
and package receipt was verified here against its own package root.

### requalify15 (2 hosts, qualification_only)

Start 22:44Z, GO AUTHORIZED only for this run, budget `spent_usd` 151.50 =
max(measured 151.50, window-1 floor 0.00). Fleet `bench-0a20f644bd86494c`,
parent `bench-8f41bbddbe9a4512`, hosts created 22:45:02.006 and 22:45:36.283.
End 22:52Z: `{"complete": true}`; receipt
`runs/bench-0a20f644bd86494c/qualification/image-receipt.json` generation
1797115722933692, sha256 `a0fcdac4…`, `runtime_sha256` `6f027f57…` = package15
manifest. Teardown: instances deleted 22:50:11-22:52:37, policy 22:52:47,
lists empty, `cleanup_verified: true`, lease released. Spend 2 hosts
22:45:02.006-22:52:37.428 = 0.2530 host-hours x USD 3.287109973 = **USD 0.83**.
GO back to `DRAFT` (verified by grep after the window launched).

### Remainder window (12 native q6 replay cells)

`patch-remainder15.py` bound the receipt (guard checks DRAFT, receipt sha256,
`runtime_sha256` == package15 manifest, image identity, schema 1, full profile,
two evidence objects). GO AUTHORIZED only for this run, budget `spent_usd`
210.02 = max(measured 152.33, window floor 210.02), skip set 80. Fleet
`bench-8cff79ab1ebe47c6`, parent `bench-b8e72c9f7b88406b`, host created
22:53:59.088.

Outcome **12/12 completed**, 0 failed, wrapper `{"complete": true}`, controller
receipt `incomplete` only because of the 80 reviewed skips (12 completed +
80 skipped = 92 planned; `_terminal_export` with `require_complete=False`, the
same tolerated-skip rule as windows 4 and 5). Archive: 12 case receipts
`completed`, 302-member export, `comparison.csv` 104 rows over 92 case IDs.
All 12 replay rows are classified `exploratory` (same sink as the distributed
replay rows: no reviewed qualified peak in the planned replay memory
admission). Every cell ran 4096 checkpoints; measured replay duration
(`result/summary.json` `phase_counts.profile.measurement_elapsed_seconds`):

| cell | owners | measured replay s |
|---|---:|---:|
| q6-replay-k1 | o1 / o2 / o5 | 19.434 / 19.218 / 19.635 |
| q6-replay-k2 | o1 / o2 / o5 | 14.406 / 14.932 / 14.826 |
| q6-replay-k4 | o1 / o2 / o5 | 14.655 / 14.768 / 14.744 |
| q6-replay-k8 | o1 / o2 / o5 | 14.552 / 15.241 / 15.121 |

`comparison.csv` carries `replay_minimum_seconds` 5 and
`replay_gate_deviation "gate_only:minimum_measurement_seconds native=5
distributed=60; repetitions=4096 unchanged"` on every native replay row.
Teardown: instance deleted 23:23:09-23:25:28, policy `bench-8cff79ab1ebe47c6-placement`
deleted 23:25:38, lists empty, `cleanup_verified: true`, `cleanup_errors: []`,
lease read returns None. Collection: 30 objects (33 bucket lines minus 3
prefixes), 690 MB, `result-inventory.json` 30 rows. Spend
22:53:59.088-23:25:28.367 = 0.5248 h at USD 3.287109973 = **USD 1.73**.
GO back to `DRAFT` (verified by grep).

## Campaign final totals (supersedes the earlier table)

`systemctl --user` units used: fair-w04, fair-w05, fair-requalify13,
fair-w3-recover, fair-w13-remainder, fair-requalify14, fair-w14-remainder,
fair-requalify15, fair-w15-remainder; all are inactive.

| Stage | Fleet | Cells | Spend USD | Cumulative |
|---|---|---|---|---|
| window 1 attempts 1-5 (old revision) | 4 fleets | 2 completed, torn down | 5.53 | 5.53 |
| window 1 option D (60b74315) | `bench-d33339c4b2fb4c3b` | 43/43, salvaged | 32.26 | 37.79 |
| window 2 (b384cbfd) | `bench-7e2c18d4f5e04fd6` | 27/27 | 28.33 | 66.12 |
| window 3 (b384cbfd, recovered) | `bench-8244fe8b0f894b33` | 29/29 | 69.79 | 135.91 |
| window 4 native (b384cbfd) | `bench-2b6310b483884dd5` | 64/64 + 28 skips | 9.05 | 144.96 |
| window 5 native partial (b384cbfd) | `bench-daa8a57224474a03` | 16/28 + 1 failed | 4.09 | 149.05 |
| requalify13 (344cb8ae) | `bench-78e47287518f48d9` | qualification only | 0.84 | 149.89 |
| remainder13 (344cb8ae) | `bench-6585b33bf1cb47f5` | 0/12 + 1 failed | 0.39 | 150.28 |
| requalify14 (41b87bbe) | `bench-bd5c7ebc5f3444af` | qualification only | 0.83 | 151.11 |
| remainder14 (41b87bbe) | `bench-89d27d13f33b45a4` | 1/12, 0 case failures | 0.39 | 151.50 |
| requalify15 (6afd0194) | `bench-0a20f644bd86494c` | qualification only | 0.83 | 152.33 |
| remainder15 (6afd0194) | `bench-8cff79ab1ebe47c6` | **12/12** | 1.73 | **154.06** |

**Measured campaign spend USD 154.06** of the USD 290 start stop and USD 300
cap. Cells measured: 99/99 distributed (43 + 27 + 29) and **92/92 native**
(64 + 16 + 12); no planned cell is missing. Every fleet of the campaign was
deleted. Final independent check at 2026-12-12T23:27Z: no `bench-*` instance,
no `bench-*` disk, no `bench-*` resource policy (only `default-schedule-1`), the
lease registry `lifecycle/active-runs.json` holds no run and the legacy lease
object is absent.

## Overnight diagnostic window diag1 (revision 3bc94c24, package receipt e23e3a0e)

Launch set `launchD1` (FairMatrix3, re-emitted 07:11Z). Paths: checkout
`final-diag1` clean at `3bc94c24ac7a1241ef6612e4b720ebd814e5dec6` (integration
base `a8380c11` plus `fair/diag1-additions`), package revision `3bc94c24`,
package receipt `e23e3a0e…`, manifest `304e9d69…`, binary `4cb3e5c9…`, source
`9241d396…`, source tree `d34d3776…`. Launch hashes: `plan.json` `44e4c2fa…`,
`launch-order.json` `bd588ce8…`, GOs `68e97fbb…` (requalifyD1), `ec0481e9…`
(01-fair_diag1_mem_1), `80324b03…` (02-fair_diag1_mem_native); budgets all
`523185c0…` with `spent_usd` 154.06, watch stop 290, cap 300. Package checks:
`grep -c fleet_memory_mib gcp_runtime.py` = 3, `nvmeof_path_probe.py` present,
`strings kv-research | grep -c poll_queues` = 3 in all three package roots.
Offline admission of all three GOs passed (`fair_campaign.admit_window_budget`
and `admit_spec`): 25/25 and 12/12 cases. Owners authorize each window; the
spend ceiling for diag1 is USD 35.

### requalifyD1 (2 hosts, qualification_only, run 06:12Z)

GO AUTHORIZED only for this run, `spent_usd` 154.06. Fleet
`bench-cb7430934f1740c5`, parent `bench-7d1b6be39b384fe3`, qualification pair
reservation 807 cents, deadline 07:12Z. Hosts created 06:13:09.692 and
06:14:01.970. End 06:22Z: `{"complete": true}`, `qualification_only: true`,
phase `qualified`. Full-profile receipt
`runs/bench-cb7430934f1740c5/qualification/image-receipt.json` generation
1797142637692982, sha256 `c8519b5c…`, `runtime_sha256` `304e9d69…` = package
manifest, image `bench-img-3012611b9ce24218-image` id 1937849582956621267,
schema 1, two evidence objects. Teardown: instances and disks deleted
06:21:29-06:21:35, policy deleted 06:21:45, lists empty,
`cleanup_verified: true`, `cleanup_errors: []`, lease released. Spend 2 hosts
06:13:09.692-06:21:35.220 = 0.26473 host-hours x USD 3.287109973 =
**USD 0.87**. GO back to `DRAFT`. Qualification-only windows emit no guest
kernel-log summary; their receipts carry the live NVMe-oF counters and the
`kernel-complete` markers only.

### Receipt patch

`patch-diag1.py` (local, same guards as `patch-remainder15.py`: DRAFT only,
receipt sha256, `runtime_sha256` == package manifest, image path and numeric
id, schema 1, full profile, two evidence objects) bound both window GOs to the
reference `{bucket, runs/bench-cb7430934f1740c5/qualification/image-receipt.json,
1797142637692982, c8519b5c…}` and `qualification_profile: full`. The native GO
already carried `config.image` = the receipt image path.

### 02-fair_diag1_mem_native (1 host, run 06:22Z)

GO AUTHORIZED only for this run. Fleet `bench-24a791db9a1d461d`, parent
`bench-0e39698f916e4939`, lease deadline 08:22Z, host created 06:23:34.559.
Outcome **12/12 completed, 0 failed**, wrapper `{"complete": true}`, unit exit
0 at 07:02:20Z; `result/progress.json` `status: completed`, `failed_cases: []`.
Cell rates (`comparison.csv`, `case_success_calls_per_second`):

| cell | ops/s | api p99 us |
|---|---:|---:|
| q1-read-uniform-s64-c1 | 106,392 | 2.844 |
| q1-put-new-s8192-c1 | 46,698 | 22.797 |
| q1-diag-poll-read-uniform-s1024-c1 | 102,877 | 4.022 |
| q1-diag-poll-put-new-s1024-c1 | 76,634 | 12.04 |
| q1-diag-poll-get-many-32-s1024-c1 | 10,102 | 94.848 |
| q1-diag-poll-read-uniform-s1024-c16 | 784,885 | 12.687 |
| q1-diag-poll-put-new-s1024-c16 | 453,361 | 74.445 |
| q1-diag-poll-get-many-32-s1024-c16 | 89,082 | 333.153 |
| q2-read-1k-800000 | 799,155 | — |
| q2-put-new-64-800000 | 706,596 | — |
| q5-diag-pub-batch32-c16 | 24,337 | 2813.235 |
| q6-replay-k1-c8 (exploratory) | 185,545 | 861.785 |

Kernel log (controller export, `kernel-logs/summary.json`): one host, collected
from journalctl, 114,293 bytes, not truncated, **`kernel_errors: false`**, all
seven patterns 0 (bad_page, bug, general_protection, internal_error, io_error,
nvme_reset_or_timeout, oops). Teardown: instance and disk deleted
06:58:48-07:01:16, policy deleted 07:01:28, lists empty, `cleanup_verified:
true`, `cleanup_errors: []`, lease read returns None. Spend 06:23:34.559-
07:01:16.837 = 0.62841 host-hours x USD 3.287109973 = **USD 2.07**. GO back to
`DRAFT`. Results collected locally under `outD1/02-fair_diag1_mem_native`
(30 objects, 12 case checkpoints, controller export, comparison 15 operation
rows).

### 01-fair_diag1_mem_1 refused at the weekly reservation ledger

GO AUTHORIZED and started 06:22:27Z, stopped before any resource:
`ValueError: weekly budget exceeded by conservative reservation`
(`gcp_budget.reserve`, `manual_campaign.py:2894`). Control log holds eight
read-only `describe` calls (images, machine-types, subnets, network-profile,
region); no insert, no create, no disk, no policy. State `phase: budget`,
`cleanup_verified: true`. GO back to `DRAFT`.

Cause: `budget/ledger.json` sums conservative ceilings for the ISO week.
Week 2026-W50 held 317,845 of the 319,300-cent limit (**1,455 free**) before
these two windows: 12-09 71,700; 12-10 181,278; 12-11 22,558; 12-12 40,695;
12-13 1,614 (requalifyD1 807 + native 807). diag1 needs 807 + 2,418 + 807 =
4,032 cents while only 3,069 were free before diag1, so the 3 h distributed
window cannot fit this week at any ordering. The distributed window's own quote
is 2,418 (2 hosts x 3 h ceiling); real spend for the whole week is about
USD 27, the ledger is conservative reservations, not invoices.

No entry of week 2026-W50 has a spend receipt under `budget/spend/<run_id>/`;
the only receipts in the bucket are `bench-68bbf96a569f1513` (2026-11-27, not in
the ledger), because the fair runner never calls `gcp_budget.record_spend`
(only `gcp_manual_compute.py:1513` does). Full ledger copy and per-entry table:
`/home/hybr1d/th/fc/ledger-W50.json`. Owner decision (2026-12-13 06:4xZ): the
reserve() accounting is the defect; #322 makes a closed window count settled
spend, FairMatrix3 re-seals on the #322 merge SHA and emits a new launch set
with a new requalification GO; the distributed half will then come from a
different package receipt than the native half, which stays on `3bc94c24`.

### diag1 state at 07:10Z

Nothing authorized: all three GOs are `DRAFT` and verified. No `bench-*`
instance, disk or resource policy exists (only `skiplist-experiments` and
`default-schedule-1`); `lifecycle/active-runs.json` holds no run; all units
(`fair-requalifyD1`, `fair-diag1-dist`, `fair-diag1-native`) are inactive.
Measured diag1 spend so far **USD 2.94** (0.87 + 2.07) against the USD 35
ceiling; cumulative campaign spend **USD 156.99** of the USD 290 stop.
The refused attempt's output directory and control log were moved to
`outD1/01-fair_diag1_mem_1-refused-0622` and
`outD1/01-fair_diag1_mem_1-control-log-refused-0622` because both the campaign
and the wrapper refuse an existing output directory; the next launch set can
reuse the same output name.

### Week 2026-W50 settlement (revision eced7b6a, #322)

Revision `eced7b6af74b8eb4dcde30a51c59b79838a08479` fetched from
`origin w4/e2a-measurement`; clean worktree `/home/hybr1d/th/fc/settle-322`
(detached). `experiments/gcp-rdma/settle_weekly_ledger.py` sha256 `9a4c1e2b…`,
identical to the branch worktree `scratch/W4/weekly-ledger-settle`.

Dry run, LaunchGuard's exact audit command (local ledger, no store):

```
PYTHONPATH=.:.. python3 settle_weekly_ledger.py \
  --ledger /home/hybr1d/th/fc/ledger-W50.json \
  --evidence /home/hybr1d/th/fc --evidence /home/hybr1d/th/fl/out --json
```

stderr `settled 16 skipped 48 errors 0 freed_cents 27619`, 64 rows. This is
LaunchGuard's 15 / 49 / 27,066 plus `bench-0e39698f916e4939` (native diag1,
closed at 07:02Z after the audit): ceiling 807, counted 254, 2,262 host-seconds,
freed 553. 27,066 + 553 = 27,619. Main approved the delta as a match.

`--from-store` over the whole bucket ledger aborts: `ValueError: lifecycle
state does not match the ledger run` (`gcp_budget._child_runs`) for
`bench-img-3012611b9ce24218`, a week 2026-W45 image-build row whose
`runs/<id>/lifecycle/state.json` carries no `run_id`. Defect for LaunchGuard: a
state that is not the row's parent must be skipped, not raised, or the
settlement must take a week scope. The write therefore used the reviewed
64-row W50 ledger, which is byte-identical to the bucket's W50 rows (no cents
difference; bucket `budget/ledger.json` has 166 rows over all weeks).

Store-aware W50 dry run (`S.settle(..., store=store, write=False)` on the W50
ledger, live bucket): 64 rows, 16 settled, 48 skipped, freed 27,619, 161 s.

Write, once:

```
PYTHONPATH=.:.. python3 settle_weekly_ledger.py \
  --ledger /home/hybr1d/th/fc/ledger-W50.json --config config.json \
  --evidence /home/hybr1d/th/fc --evidence /home/hybr1d/th/fl/out \
  --write --json
```

stderr `settled 16 skipped 48 errors 0 freed_cents 27619`; 16 immutable
receipts under `budget/spend/<run_id>/fleet.json` (objects 20 -> 36). Row set
and generations: `/home/hybr1d/th/fc/settlement-write.jsonl`,
`/home/hybr1d/th/fc/settlement-receipt-generations.json`.

Verification: every receipt matches its settled row (hosts, host_seconds,
estimated_cents, ceiling_cents, kind `fleet-spend`, run_id); all 16 generations
and sha256 values unchanged after the write; a second store-aware dry run
reports all 64 rows skipped, the 16 as `already has recorded spend`. Week
2026-W50 effective total 290,226 of 319,300 cents, **free 29,074** (USD 290.74).
The distributed diag1 window's 2,418-cent quote now fits with 6,656 cents to
spare (290,226 + 2,418 = 292,644).
The settlement rewrote nothing in the ledger: `budget/ledger.json` bytes are
identical before and after the write (sha256 `a5ee3638…`); the receipts change
only the amounts read by `reserve()`/`report()`.
Pre-merge check of the #324 fix (worktree `/home/hybr1d/th/fc/settle-324` at
`298d4c85`, script `7f1cd6e7…`, `gcp_budget.py` `9a164b7a…`):
`--from-store --config config.json --week 2026-W50 --evidence
/home/hybr1d/th/fc --evidence /home/hybr1d/th/fl/out --json` returned
`settled 0 skipped 64 errors 0 freed_cents 0` with no raise from
`bench-img-3012611b9ce24218`; the 16 written receipts appear as
`already has recorded spend` and the week total stays 290,226 (free 29,074).
Log: `/home/hybr1d/th/fc/settlement-fix-dry.jsonl`.

Spend precision note for diag1: host lifetimes are 952.985 s (requalifyD1, two
hosts) and 2,262.278 s (native), so the measured compute spend is 0.870341 +
2.065453 = **USD 2.936**, and the campaign cumulative is **USD 156.996**
(rounds to 157.00, not 156.99). The weekly settlement counts the same windows
at the ceiling ratio: 107 + 254 = 361 cents, consistent with the 14500/11834
surcharge used by the reservations.
Post-merge settlement check at `7d2ab7ba` (the #324 squash, worktree
`/home/hybr1d/th/fc/settle-merged`): `--from-store --week 2026-W50` gives
`settled 0 skipped 64 errors 0`; the same command without `--week` over the
whole 166-row bucket ledger gives `settled 0 skipped 166 errors 0 freed 0`, with
no raise from `bench-img-3012611b9ce24218`. Logs
`/home/hybr1d/th/fc/settlement-merged-dry.jsonl` and
`/home/hybr1d/th/fc/settlement-merged-full.jsonl`.

## Archive (2026-12-13)

`/home/hybr1d/th/fc/out12` (windows 2-5 raw outputs, 3,342 files, 18,535,491,330 bytes) moved to the desktop at `~/th/fc-archive/out12` after a file-count and byte-count match, to free laptop disk for diag1.

### diag1 second attempt: launchD2 (revision 504bc302, receipt 7fe837b6)

Launch set `launchD2`, re-emitted after #319/#322/#323/#324 and #320. Checkout
`final-diag1b` clean at `504bc3023c355465ac2892e5af5d24a1579b6986`, tree
`478d3949…`; package receipt `7fe837b6…`, manifest `090ad600…`, binary
`f512d440…`, source `0e225b65…`. Two launchable GOs (requalifyD2,
01-fair_diag1_mem_1); the native GO is under `not-for-launch/` because the
native half already ran on 3bc94c24 (fleet bench-24a791db9a1d461d). Package
checks pass in both roots (fleet_memory_mib 3, probe present, poll_queues 3);
offline admission 25/25 for both; `max_failed_cases` 0.

#### requalifyD2 (2 hosts, qualification_only)

Fleet `bench-ba0db032451d4805`, parent `bench-70c66f6150e6442e`, hosts created
10:34:45.237 and 10:35:38.338, deleted 10:42:38-10:42:39. Receipt
`runs/bench-ba0db032451d4805/qualification/image-receipt.json` generation
1797158333045355, sha256 `b9675ad0…`, `runtime_sha256` `090ad600…` = package
manifest, image id 1937849582956621267, schema 1, evidence 2. Teardown
`cleanup_verified: true`, `cleanup_errors: []`, lease released. Spend 894.953 s
= 0.248598 h x USD 3.287109973 = **USD 0.82**. GO back to `DRAFT`.

#### 01-fair_diag1_mem_1: first case failed, window aborted

Patch: `patch-diag1.py` bound the receipt, then `config.image` was filled with
the receipt image path. That fill is mandatory: `gcp_image.admit_image`
(`gcp_image.py:481-484`) requires a custom image path once a receipt is pinned,
and the emitted GO carried `image: ""`.

Started 10:43:32Z. The budget phase that refused the first attempt passed:
reservation 2,418 cents written, phase `pair`, fleet `bench-4b290d40887241ee`
with hosts created 10:47:13.186 and 10:47:47.563, both RUNNING 10:48:46Z.

Case 0, `q1-kernel-trace-read-poll0` (case_kind `nvmeof_stage_trace`), failed at
10:52:17Z: `RuntimeSafetyError: guest RPC failed or receipt identity mismatch:
SafetyError: fio floor export requires an owned quiescent owner`. The controller
stopped with `SafetyError: failed cases exceed max_failed_cases`; 0 completed, 1
failed, 24 not attempted. Teardown: instances deleted 10:52:44-10:55:10, policy
deleted 10:55:21, `cleanup_verified: true`, `cleanup_errors: []`, lease read
returns None. Spend 917.748 s = 0.254930 h = **USD 0.84**.

Root cause (code, not infrastructure): the owner-side guard for action
`nvmeof_floor_export` (`cloud_controller.py:3745-3753`) admits `case_kind` only
in `("fio_floor", "nvmeof_floor")`, but `_open_nvmeof_namespace`
(`cloud_controller.py:6234-6261`) sends every trace case through the same action
with the full job (`case_kind: nvmeof_stage_trace`) and `quiescent: true`. The
trace handler `run_stage_trace` (`:6402`, dispatch `:6727`) is never admitted by
that guard. A fix also needs the validator: `:3755` calls
`cloud_campaign.validate_floor_job(job)`, which rejects the trace job shape, so
the export route needs a trace branch (`nvmeof_path_probe.validate_trace_job`
plus the trace image sizing) or a dedicated trace export action. This is
deterministic: every matrix run of diag1 starts with a trace cell, so no window
can pass until the guard admits it.

Kernel logs (case archive and controller export): host 1 (coordinator) all seven
patterns 0; host 2 (owner) `io_error: 1`,
`Dec 13 10:50:43 ... Buffer I/O error on dev nvme2n1, logical block 262128,
async page read`, before the case started (10:52:05) and outside the four hard
patterns (bad page, BUG, Oops, general protection = 0). Poll evidence for
`lane_poll_unsupported_grants` is absent because no polled KV cell ran.

State at 10:57Z: both launchD2 GOs `DRAFT`; no `bench-*` instance, disk or
policy; lease empty. diag1 measured spend 0.870 + 2.065 + 0.817 + 0.838 =
**USD 4.590**; campaign cumulative **USD 158.65** of the USD 290 stop and the
USD 300 cap.

#### Owner `Buffer I/O error` identity (diag1 second attempt)

Device: **not** a local SSD. `nvme2n1` is a transient namespace of the owner's
own loopback NVMe/TCP target. The journal of `bench-4b290d40887241ee-1`
(`cases/fair_diag1_mem_1-q1-kernel-trace-read-poll0-r0-…/kernel-logs/host-2.txt`,
lines 1195-1212) reads:

```
10:50:43.519640 nvmet_tcp: enabling port 1001 (127.0.0.1:4421)
10:50:43.521642 nvmet: Created nvm controller 1 for subsystem
  nqn.…:db-7fceb306d491bea32aa91a85700c2720-p00000000-sub-a669c3d3-… for NQN
  nqn.…:db-7fceb306d491bea32aa91a85700c2720-p00000000-commission
10:50:43.521658 nvme nvme2: creating 4 I/O queues
10:50:43.521744 nvme nvme2: mapped 4/0/0 default/read/poll queues
10:50:43.522644 nvme nvme2: new ctrl: NQN "…-sub-a669c3d3-…", addr
  127.0.0.1:4421, hostnqn "…-commission"
10:50:43.522721 nvme nvme2: Removing ctrl: NQN "…-sub-a669c3d3-…"
10:50:43.523641 block nvme2n1: no available path - failing I/O
10:50:43.523724 block nvme2n1: no available path - failing I/O
10:50:43.523779 Buffer I/O error on dev nvme2n1, logical block 262128, async page read
```

The controller is the owner's **commissioning** connection: the live target
privately reads namespace geometry over loopback TCP before publishing over
RDMA (`gcp_image.py:433`; `gcp_live_qualification.py:677-758` reserves
`commissioning_service` 4421 and `commissioning_port_id` 1001; the owner-side
code is `benchmarks/kv-research/src/backends/tidehunter/live_qualification.rs:169`,
"owner commissioning controller for the same subsystem"). The owner's real local
SSD is `/dev/nvme0n1` (`scratch_devices: {"local-ssd": "/dev/nvme0n1"}` in
`bench-4b290d40887241ee-1-diagnostic.json`).

What read it: the kernel block layer itself. `async page read` is readahead, and
the two `no available path` lines one millisecond before the error show the
partition-scan/readahead path of the freshly appeared block device racing the
controller removal. Logical block 262128 is an offset inside the namespace
image; neither the namespace size nor the logical block size is in the
collected evidence (the export manifests use 4096 B blocks, so at that block
size the offset is near the end of a ~1 GiB image; with 512 B blocks it is
about 128 MiB). The claim is therefore only "a read near the end of the
commissioning namespace". The same create/remove sequence at 10:50:38-10:50:41 and at
10:50:42 produced no failed I/O, so the race is intermittent, and it happens
during fleet preparation, before case 0 started (10:52:05). No measurement is
affected, but it sets `kernel_errors: true` in the controller receipt through
`io_error`.

Fix direction, not applied: quiesce the block device before the commissioning
controller is removed (delete the namespace device or `udevadm settle` /
`blockdev --flushbufs` after the geometry read), in the owner commissioning path
or the guest wrapper. Owner: KernelPath or the guest-target author.

### diag1 third attempt: launchD3 (revision f156a35e, receipt e667c810)

Package from `f156a35e51a28e1bc31e1dd566f58efadac3a2b1` (fix #327 admits
`nvmeof_stage_trace` in the owner `nvmeof_floor_export` guard, validates the
trace job with `nvmeof_probe().validate_trace_job`, and keeps the write scratch
file for trace jobs; offline replay of the real owner guard over the six diag1
kernel cells is in the fixture). Receipt `e667c810…`, manifest `dfb8756e…`,
binary `18175347…`, source `2c89dd14…`, tree `17b8aef4…`; budgets spent 158.65,
stop 390, cap 400.

First start failed before any resource: both GOs carried
`package_dir=/home/hybr1d/th/fc/packageD3`, which has the receipt but no
`spec.json`, so the runner raised
`FileNotFoundError: /home/hybr1d/th/fc/packageD3/spec.json`
(`manual_campaign.py:2846`) with no instance and no lease. The per-stem roots
`launchD3/package-roots/<stem>` exist. FairMatrix3 re-emitted both GOs with
`package_dir=launchD3/package-roots/<stem>` (D2 shape); re-verified here: each
root's `spec.json` equals the GO spec, the receipt digests equal
`qualified_package`, the packaged `runtime/bin/kv-research` sha256 equals the
receipt `binary_sha256`, and both GOs re-admit 25/25 with `spent_usd` 158.65.
The redundant in-place patch was a no-op; the emitted value was already
correct.

### launchD3 run: requalifyD3 OK, 01 failed on the second kernel defect

RequalifyD3 (fleet `bench-e94e75fe04e24fc0`, parent `bench-063bf765736d4e76`,
hosts created 11:38:45.976/11:39:20.180, deleted 11:46:08.598/11:46:10.704):
`{"complete": true}`, receipt generation 1797162152028036, sha256 `1818c088…`,
`runtime_sha256` `dfb8756e…` = package manifest, image id 1937849582956621267,
schema 1, evidence 2; teardown `cleanup_verified: true`. Spend 853.146 s =
0.236985 h = **USD 0.78**. GO back to `DRAFT`.

01-fair_diag1_mem_1 started 11:46:49Z, budget phase passed, fleet
`bench-4ad5c44790e343a6` (hosts created 11:49:59.070/11:50:33.784). Case 0
`q1-kernel-trace-read-poll0` failed again, now past #327's guard, with
`FioFailure: InfrastructureError: command failed (1): … campaign_targets.py
target-setup … campaign-targets: manifest changed during validation`. Controller
stopped (`failed cases exceed max_failed_cases`); teardown instances deleted
11:55:40-11:58:06, policy 11:58:17, `cleanup_verified: true`,
`cleanup_errors: []`, lease empty, GO back to `DRAFT`. Spend 935.790 s =
0.259942 h = **USD 0.85**.

Root cause (second deterministic defect of the same feature): a read export
writes its manifest without a `file` key —
`cloud_controller.py:3786-3792` adds `"file": scratch` only when
`scratch != "image.wal"` — while `experiments/nvmeof/manage.py:134-138`
injects `data["file"] = "image.wal"` when the key is absent. Then
`experiments/nvmeof/campaign_targets.py:109-114` compares the raw parsed file
with the normalized dict and raises "manifest changed during validation".
Every read export (trace read cells and any floor read cell) fails this way;
write exports carry `floor-scratch.bin` and pass. Minimal fix: always write
`"file": scratch` into the manifest (self-describing), or compare after
normalization. Owner: LaunchGuard/FairMatrix3.

Kernel logs: coordinator all seven patterns 0; owner `io_error: 2`, both the
already-described commissioning race at 11:52:55.986 and 11:53:24.473
(`nvme2n1: no available path` then `Buffer I/O error … logical block 262128,
async page read`); bad page/BUG/Oops/general protection all 0.

diag1 measured spend now 4.590 + 0.779 + 0.855 = **USD 6.224**; campaign
cumulative **USD 160.28**.

### diag1 remainder attempt: launchD3r2 (revision 6cf730e7)

Reviewed remainder: the diag1 plan now has a window for `fair_diag1_mem_1`
whose skip set is exactly the six kernel cells (#331), 19 runnable cases,
matrix hash bf4bcc7e, spec unchanged. Package rebuilt from `6cf730e7` with the
Valkey-bearing spec: receipt `1dea234b…`, manifest `747ae0c3…`, binary
`795a2e9f…`, source `9af599d3…`, tree `201f71e8…`; `runtime/bin` holds
kv-research, valkey-server, valkey-cli, valkey-benchmark; checkout
`final-diag1d` clean at 6cf730e7; both roots' receipts and specs match;
`_admit_package` passes; admission 19 runnable + 6 skipped, spent 160.28.

RequalifyD3r (fleet `bench-4a799eb1c12d49ef`, hosts created 12:35:13.370/
12:35:46.589, deleted 12:42:31.761/12:42:40.311): `{"complete": true}`, receipt
sha256 `80bfba6e…` generation 1797165535560182, runtime `747ae0c3…`, image id
1937849582956621267, teardown clean. Spend 852.113 s = 0.236698 h = **USD 0.78**.

01-fair_diag1_mem_1 pinned to that receipt, config.image filled, AUTHORIZED and
launched 12:43:17Z. Fleet `bench-6634bed2dd034637` (hosts created
12:46:10.387/12:46:44.993), phase pair, then the first runnable cell
`q6-replay-k1-c8-o1` failed at 12:52:30:

```
kv-research: replay measurement shorter than required minimum; finite keys are not reused
```

Client exit 1 after 72 s; measured replay 36.531 s (4096 checkpoints,
`result/summary.json` `phase_counts.profile.measurement_elapsed_seconds`), gate
`minimum_measurement_seconds` 60. The distributed replay is now faster than the
gate; the campaign-D rule (native 5 s, distributed 60 s) assumed a slower
distributed replay. Controller error `InfrastructureError: RuntimeError: core
workload failed without an unsuccessful recorded sample`; its cleanup note is
`initiator drain unconfirmed; shared owner data retained` (the replay client
died mid-measurement). Teardown: instances deleted 12:54:24-12:56:53, policy
12:57:05, `cleanup_verified: true`, `cleanup_errors: []`, lease empty. Spend
1,243.629 s = 0.345453 h = **USD 1.14**.

Kernel logs: both hosts, all seven patterns 0, `kernel_errors: false` (no
commissioning race this run).

Cells: 6 skipped (kernel), 1 failed (replay), 12 not attempted. Cell order
confirms the skip: the 19 runnable cases start with the replay cell, so no other
cell ran. Remedy is a bound change, not an engine change: raise `repetitions`
(4096 -> ~8192 at the measured ~112 checkpoints/s) or lower the distributed
`minimum_measurement_seconds` for diag1, both a reviewed matrix change.

diag1 measured spend now 6.224 + 0.778 + 1.136 = **USD 8.138**; campaign
cumulative **USD 162.20**.

## diag1 fourth attempt: launchD4 (revision 096ad753, receipt ce7c6dde)

One package serves D4 and the reduced next window: checkout `final-d4n1` clean
at `096ad7536bcee1abf247346d5ecdc5fe776700b7`, package receipt `ce7c6dde…`,
manifest `e9e5aa0d…`, binary `cb9f3c92…`, source tree `9b9db717…`, campaign
receipt source `041dde13…`; `runtime/bin` holds kv-research, valkey-server,
valkey-cli, valkey-benchmark. Final set hashes (13:28Z, after the
transient two-GO write settled): `plan.json` `31af95cd…`,
`launch-order.json` `1a7617e7…`, `requalifyD4-go.json` `f4c940ac…`,
`01-fair_diag1_mem_1-go.json` `bb8a1ed0…`, `01-…-budget.json` `f120c9bd…`.
The hashes of the emitted `01` and its budget changed by the pin and the
spent update; the recorded values are the post-pin DRAFT state. Offline preflight on both GOs: checkout HEAD equals GO
revision and clean, spec equals package spec, binary sha equals the receipt,
qualified_package equals the receipt on four digests, `_admit_package` and the
three admissions pass; outD4 absent; the two wheel paths exist. Both GOs DRAFT
until launch; the amount carried was spent 162.20 and the `01` GO spec is 25
diag1 cells with 0 skips (matrix `107fe5049560`).

### requalifyD4 (2 hosts, qualification_only, 13:32-13:40Z)

GO AUTHORIZED for this run only, `spent_usd` 162.20. Fleet
`bench-c8f1f53334884183`, hosts created 13:32:24.931/13:33:04.689. End
13:40:14Z, `{"complete": true}`, phase `qualified`, image receipt sha256
`f3551a35…` generation 1797168970531572, object
`runs/bench-c8f1f53334884183/qualification/image-receipt.json`, runtime
`e9e5aa0d…` = package manifest, image id 1937849582956621267, schema 1, two
evidence objects. Teardown: instances deleted 13:39:45.087/13:39:51.981, no
disk, no policy, `cleanup_verified: true`, `cleanup_errors: []`, lease empty.
Spend 847.447 s = 0.235402 h = **USD 0.774**. GO back to `DRAFT`.

Pin: `pin-d4n1.sh` (FairMatrix3's reviewed set tool, run once by the operator)
bound `image_qualification` `f3551a35…` and `config.image` = base image into
the D4 `01` GO and the five `launchN1` GOs, then re-admitted each: ceilings
2418, 9668, 4834, 2418, 2418, 1210, all with spent 162.20. The D4 budget
document was then set to the measured spend 162.97 and the patched GO
re-admitted PASS. `launchN1` was later voided by the owner (choice C) and is
not launched.

### 01-fair_diag1_mem_1: first cell completed, window aborted on monitoring

GO AUTHORIZED for this run only. Unit `fair-diag1-d4` started 13:41:29Z
(first control-log call 13:41:38.541), budget phase 13:42:25, fleet
`bench-d4497831e3d549f0` hosts created 13:44:57.639/13:45:31.135, phase
`pair` 13:46:20, `suite` 13:49:32. Case 0
`q1-kernel-trace-read-poll0` (case_kind `nvmeof_stage_trace`) ran
13:49:41.774-13:50:00.588 and its receipt is `status: completed`.

At 13:50:06 the controller stopped with `monitoring failed; refusing the next
benchmark case` (`controller-outcome.json`); the controller refused case 1. Cell count:
**1 completed, 24 not attempted**. Unit exit 1 at 13:54:21. Teardown:
instances deleted 13:52:47.849/13:52:49.827, policy deleted, lists empty,
`cleanup_verified: true`, `cleanup_errors: []`, lease empty, spend receipt
`budget/spend/bench-a9ed2e46065548c3/fleet.json` (hosts 2, host_seconds 911,
estimated 102 cents, ceiling 2418). GO back to `DRAFT`.

Root cause (third deterministic defect of the kernel-cell feature, in the
monitor, not the engine). `campaign_monitor.finish_case` treats a completed
non-standalone case as needing `kv_observer_snapshot_final == 1`
(`campaign_monitor.py:893-897`), and that metric is 1 only when the selected
`result/` directory holds `metrics.prom` (`exporter.py:63-107` via
`campaign_exporter.benchmark_payload:2471-2476`). A probe case writes no
`result/` at all: the case checkpoint archive holds no `result/` member, and
the exported monitoring series show `kv_observer_snapshot_final 0` and
`kv_observer_data_available 0` for the whole 13:49:58-13:50:05 range while
`kv_observer_case_terminal` and `kv_observer_case_status{status="completed"}`
turn 1 at 1797169798.353. `nvmeof_stage_trace` and `nvmeof_floor` are missing
from `STANDALONE_CASE_KINDS` (`campaign_monitor.py:47-48`), which is the list
the same function uses to select the terminal metric for a case with no KV
producer. Every completed kernel cell therefore always misses the terminal
observation, and `snapshot_export` records the gap and fails the window. The
one-line fix is to add both case kinds to that tuple; no engine change. With
the standalone branch the same recorded series satisfy the expression:
`kv_observer_case_terminal` and `kv_observer_case_status{status="completed"}`
are both 1 at scrape timestamp 1797169798.353, which is after the published
1797169798.134, so the terminal observation would have completed on the same
scrape. Fix sufficiency is arithmetic on the recorded series; the mechanism is
measured.

Kernel logs: host 1 all seven patterns 0; host 2 `io_error: 1`, the owner
commissioning race again at 13:48:20.765 (`nvme2n1: no available path` twice,
then `Buffer I/O error on dev nvme2n1, logical block 262128, async page read`),
during target commissioning before case 0; bad page, BUG, Oops and general
protection 0 on both. `lane_poll_unsupported_grants` is still unmeasured: no
polled cell ran.

Spend: 908.902 s = 0.252473 h = **USD 0.830**. diag1 measured spend 8.138 +
0.774 + 0.830 = USD 9.742; campaign cumulative **USD 163.80** of the USD 390
stop and the USD 400 cap.

Set state after the window: both launchD4 GOs `DRAFT`, `launchN1` void (owner
choice C: 102 cells, four windows, one requalification, package from c2b9f9dc
with #329, to be handed as a new set), no bench-* resource, lease empty, week
2026-W50 ledger effective 290,867 + the two settled windows of this set.

## Reduced campaign R1: requalifyR1 and the diag1 rerun (revision 99345407)

Set `launchR1`: checkout `final-r1` clean at
`99345407077ed5c08ae35609954a08a33c3c6ce6` (monitor fix: `STANDALONE_CASE_KINDS`
now holds `nvmeof_floor` and `nvmeof_stage_trace`; two more probe-path fixes in
`analyze.py`/`cloud_campaign.py`), package `packageR1` receipt `5e77b150…`,
manifest `0882477180…`, binary `f1b23d32…`, tree `b124a720…`, Valkey trio in
`runtime/bin`. Six GOs (diag requalify + diag 01 + four reduced), all DRAFT,
`spent_usd` 163.80, stop 390, cap 400. Offline preflight on all six: checkout
HEAD equals GO revision and clean, spec equals package spec per root, binary
sha equals the receipt, qualified_package equals the receipt on four digests,
`_admit_package` and the admissions pass; outR1 absent; no bench resource;
lease empty. `launchN1` renamed `launchN1.void` by the owner and never used.

### requalifyR1 (2 hosts, qualification_only, 14:35-14:47Z)

GO AUTHORIZED for this run only. Fleet `bench-612c6227094b4950`, hosts created
14:39:14.564/14:39:50.235, deleted 14:46:38.090/14:46:41.645. `{"complete":
true}`, phase qualified, image receipt sha256 `1fd41c51…` generation
1797172974681621, runtime `0882477180…` = manifest, image id
1937849582956621267, schema 1, two evidence objects. `cleanup_verified: true`,
`cleanup_errors: []`, lease empty. Spend 854.937 s = **USD 0.780**. The runner
reserved 807 cents for the qualification-only window (1 h), below the 2,418
admission quote from `reservation_quote`. GO back to DRAFT.
`pin-r1.sh` bound `1fd41c51…` into the diag 01 and the four reduced GOs and
re-admitted them (2418, 7250, 3223, 2418, 1612).

### 01-fair_diag1_mem_1: 25 of 25 cells completed, report assembly failed

GO AUTHORIZED for this run only; budget document set to the measured 164.58.
Unit `fair-diag1-r1` started 14:48:20Z, budget phase 14:49:13, fleet
`bench-4e29f96351214a63` hosts created 14:51:37.768/14:52:12.942, pair
14:53:08, suite 14:56:18. Every cell completed: **25 completed, 0 failed**, the
last at 16:26:56 (`q1-put-new-s8192-c1`); progress `failed_cases: []`. All six
kernel cells completed first, which confirms the monitor fix: no terminal
observation gap, and the suite advanced past each probe cell.

The window nevertheless ended as a failure. `cloud_controller.export` builds
the full report through `cloud_campaign.report()`, which validates every
focused artifact; `analyze.py:439` admits phase operations only from
(`dataset_preload`, `export_copy`, `target_setup`, `backend_deploy`,
`target_teardown`, `standalone_case`), while `cloud_controller.py:6408` records
a **`prewrite`** span for every floor-write cell. The two floor-write cells
therefore raise `ValueError('invalid phase operation')`; `export` writes
`report-error.json` with that error and falls back to `{"complete": False,
"report_error": …}`. `gcp_runtime.execute_campaign` (`:1156`) then reads
`report['planned_cases']`, absent from the fallback, and raises `KeyError:
'planned_cases'`. Unit exit 1 at 16:32:37; `results/receipt.json` status
`incomplete`, error null, `report-error.json` holds the causal ValueError.

Two fixes: add `prewrite` to the `phase_timing` allowlist in `analyze.py:438`;
make `gcp_runtime.py:1156` read the report with `.get` (or `complete` only) so
an export fallback cannot replace the causal error with a KeyError. Both are
report-path defects; no engine change.

What the window did produce: case checkpoints for all 25 cells, the controller
export, and per-case receipts. Kernel logs clean on both hosts (all seven
patterns 0, `kernel_errors: false`; no commissioning race this run).
`lane_poll_unsupported_grants` is **0 on each of the 6 polled KV cells** (poll 4:
read, put-new and get-many at c1 and c16); their 6 poll-0 controls also report 0,
and the kernel probe cells expose no lane counter. Teardown verified: instances deleted 16:29:48.881/16:29:50.569,
no disk, no policy, `cleanup_verified: true`, `cleanup_errors: []`, lease empty,
spend receipt `budget/spend/bench-f0e7d23252304326/fleet.json` (host_seconds
11752, estimated 1315 cents, ceiling 2418). GO back to DRAFT.

Spend: 11,748.740 s = 3.263539 h = **USD 10.728**. Campaign cumulative
164.58 + 10.728 = **USD 175.31** of the USD 390 stop and the USD 400 cap.

Sequence stopped here by the owner's rule (stop on first failure). The four
reduced windows did not run. Their GOs stay DRAFT with spent 163.80 until a
new package carries the two report-path fixes.

### R1 disposition and launchR1b

Owner decision: diag1 is harvested offline from the R1 case archives (the fixed
report over the real root completes 25/25); no diag1 rerun. #340 fixes both
report defects (analyze `prewrite` allowlist, `gcp_runtime` report read) at SHA
`3e6a0a89`; FairMatrix3 builds `launchR1b` with one requalification and the four
reduced windows. The reduced windows of `launchR1` never ran.

`launchR1` set hashes before the rename: `launch-order.json` `ada7816f…`,
`diag/requalifyR1-go.json` `d45ae619…` (AUTHORIZED then DRAFT),
`diag/01-fair_diag1_mem_1-go.json` `444848a7…`, its spec `5dc53510…`, budget
`518ef39e…`; `reduced/01` GO `3f9dc89f…`, `reduced/02` GO `ce269b6b…`,
`reduced/03` GO `78bc0b4b…`, `reduced/04` GO `20e023b9…`, budgets all
`ca189561…`, `reduced/plan.json` `2db35c5f…`. The set was renamed
`launchR1.spent` and its GOs must never be launched.

Local artifacts: `outR1/01-fair_diag1_mem_1` (2.5 GiB), controller export
`sha256 f0480b04…` equals `results/receipt.json`, 25 case archives present.
The laptop root filesystem held only 796 MiB free when the window ended
(907 GiB, 99% used); 14 GiB free after removing a temporary extraction. Any
further window needs more headroom (each distributed window lands ~2.5 GiB).

### R1b window 2: gcloud credentials expired mid-window (21:02Z), monitoring blind

Unit `fair-r1b-w2` (2 hosts, 36 cells, deadline 23:21:16Z) started 19:20:56Z
and is still `active` with `NRestarts=0` at 21:22Z. It completed cell 16 at
20:56:20Z (`case_index` 16, `failed_cases: []`, 0 failed) and stalled after.

At 21:02:06Z the controller's bucket polling began to fail: the unit log holds
`credential attempt 1..22 failed; re-authenticate gcloud`
(`outR1b/02-fair_nextreduced_mem_1.log`, 22 lines). Cause: the user credential
refresh returns `invalid_grant`, subtype `invalid_rapt` (org reauth policy), so
both `gcloud auth print-access-token` and the ADC file
(`~/.config/gcloud/application_default_credentials.json`) fail. The guest
token minted at launch (`credentials-gate.json`, issued 19:21:05Z, expire
20:21:05Z) could no longer be renewed. First failing gcloud log:
`~/.config/gcloud/logs/2026.12.13/22.02.06.573022.log` (CET = 21:02:06Z).

Effect: the local controller sits in `gcp_runtime` mailbox wait
("terminal response missing before deadline") and retries with a ≤60 s backoff
until the deadline. Hosts keep their own instance-SA credentials, so cell 17
may still complete on the host, but nothing can be read back, no progress can
be observed, and the deadline teardown (`Compute.cleanup`) cannot run without
credentials. The guests' own poweroff guard (`gcp_poweroff.serve_idle`,
`poweroff_deadline`) stops the VMs at the deadline regardless; instance
deletion then needs a working gcloud.

Cannot verify at this time: instance list, progress, teardown, spend. The
control log's last record is 19:27:33Z (launch-phase gcloud only), so
`spend-window.py` has no delete records yet.

Recovery: `gcloud auth login` then `gcloud auth application-default login` as
`loris.tran@epfl.ch`; the unit's retry loop resumes without a restart. Window 2
GO must then be set DRAFT after its run. Windows 3
(`03-fair_nextreduced_kernel`, 12 cells) and 4
(`04-fair_nextreduced_mem_native`, 42 cells) preflight cleanly except the
quiescence checks (window 2 instance/disk/policy/lease/unit are this window's);
both stay DRAFT and on hold until window 2 is verified.

Recovery: credentials restored 21:24Z (`gcloud auth login` + ADC as
`loris.tran@epfl.ch`); `gcloud compute instances list` shows both
`bench-e738b8c46a0f418b-0/-1` RUNNING (skiplist-experiments TERMINATED,
untouched). The unit's retry loop resumed with no restart. Progress at
21:24:10Z is `case_index` 21, 0 failed, `remaining_work_seconds` 5,406: the
hosts kept executing through the blind interval 21:02:06-21:24Z, so no cell
was lost; the controller read the queued mailbox receipts back to back.

### R1b window 2 end: 33/36 cells, one replay cell failed, teardown clean

Unit `fair-r1b-w2` stopped 22:26Z (not the deadline) after the coordinator
aborted on case index 33. Instances deleted
`bench-e738b8c46a0f418b-0` 22:26:22.811Z and `-1` 22:26:17.571Z.

Cells: 33 completed, 1 failed, 2 never attempted.
- Failed: `fair_nextreduced_mem_1-q6-replay-k4-c8-o1-r0-4bb74d80137a2363477f`
  (index 33).
- Not attempted: `…-q6-replay-k4-c8-o1-r1-f5f951722fa30244f054`,
  `…-q6-replay-k4-c8-o1-r2-c5f8d3a33de7cd40aae9`.
- `failed_cases: []` in progress.json; the failure is a coordinator error, not
  a recorded sample: `RuntimeError: core workload failed without an
  unsuccessful recorded sample`, wrapped by `InfrastructureError` at
  `cloud_controller.py:8384`.

Causal error (case archive `client.log`, `/tmp/fail1` extraction today):
`kv-research: replay measurement shorter than required minimum; finite keys
are not reused`, then the client unit `failed, exit-code 1`. Config:
`mainnet_replay`, `repetitions` 4096, `minimum_measurement_seconds` 15.0,
pipeline depth 4, c8. `mainnet_replay.rs:1906` asserts
`elapsed >= minimum_measurement_seconds`; at concurrency 8 the 4096-repetition
trace finishes inside 15 s, and the client deliberately refuses to loop a
finite key set. The three `q6-replay-k4-c1` cells passed at the same
repetition count; only c8 is too fast. So the defect is the replay sizing in
the matrix (repetitions must cover >= 15 s of work at the target concurrency),
not the engine and not the transport.

Consequence for the other windows: `04-fair_nextreduced_mem_native` carries
the same three cells (`q6-replay-k4-c8-o1-native`, indices 39-41), so it would
fail identically. Window 3 (kernel) carries no replay cell.

Kernel logs: `kernel-logs/launcher-summary.json`, both hosts collected, all
seven patterns 0 (bad_page, bug, general_protection, internal_error, io_error,
nvme_reset_or_timeout, oops), `kernel_errors: false`.
`lane_poll_unsupported_grants`: 0 on every one of the 12 polled KV cells
(`lane-poll-check.py` over the 34 archives).
Teardown: `cleanup_verified: true`, `cleanup_errors: []`, no `bench-*`
instance/disk/policy, lease registry empty, only `skiplist-experiments`
TERMINATED and the two `default-schedule-1` policies present. The channel
error text also carries `cleanup owner_storage: initiator drain unconfirmed;
shared owner data retained`; the data died with the instances, and the fleet
cleanup itself proved clean.

Spend: 21,895.809 host-s = USD 19.993 (`spend-window.py
outR1b/02-fair_nextreduced_mem_1-control-log`). Campaign cumulative
217.34 + 19.993 = **USD 237.33** of the 390 stop.
Window 2 GO back to DRAFT. No relaunch; a remainder emit must also fix the
replay sizing, or the same cell fails again.

### R1b window 3 launch note (operator)

Window 3 (`03-fair_nextreduced_kernel`, 12 kernel cells, 2 hosts) GO set to
`spent_usd` 237.33 and launched 22:37Z after `op-window.sh check` passed.
Two aborted starts preceded it, both costing no host time:
1. `op-window.sh launch` with a relative GO path: the unit's working
   directory is the repo, so `run-focused-gcp-campaign.py` could not open
   `launchR1b/reduced/03-…-go.json` (`FileNotFoundError`).
2. the third argument of `op-window.sh launch` is the **parent** output
   directory (`outR1b`), not the stem directory: the helper's `mkdir -p`
   pre-creates it, and `manual_campaign.run` then refuses with
   `FileExistsError` on its own `out.mkdir(exist_ok=False)`. Pass
   `/home/hybr1d/th/fc/outR1b` and use an absolute GO path.
Leftovers of attempt 2 moved to `outR1b/03-refused-2228*`. No lease was
taken and no instance was created by either attempt.

### R1b window 3 (kernel): 12/12, clean

Unit `fair-r1b-w3` launched 22:37Z (spend 237.33), fleet
`bench-37a0a8be52b94cd9` (2 hosts), finished 23:05Z, unit exit 0,
`{"complete": true}`. 12/12 cells completed, 0 failed, `receipt.json`
status `completed`, error null.

Kernel logs (`kernel-logs/launcher-summary.json`, observed 23:02:17Z): both
hosts collected, all seven patterns 0, `kernel_errors: false`.
`lane_poll_unsupported_grants`: no lane counter in the 12 cells
(`nvmeof_floor` and `nvmeof_stage_trace` expose none; poll 0 and poll 4 both
`grants=None`), same as the R1 diag1 probe cells.
Teardown: `cleanup_verified: true`, `cleanup_errors: []`, no `bench-*`
instance/disk/policy, lease registry 0 runs; instances ran
22:39:05-23:04:47Z and 22:39:58-23:04:47Z.
Spend: 3,030.819 host-s = USD 2.767. Campaign cumulative
237.33 + 2.767 = **USD 240.10** of the 390 stop.
Window 3 GO back to DRAFT.

### R1b tail set: requalification and two windows launched

`launchR1bTail` (revision `bb95094d`, package receipt binary `ae3554258732…`)
carries the replay-sizing fix (#341) in all three package roots. Spend set to
240.10 for the requalification and 240.89 for both windows.

- `requalifyR1b` (unit `fair-r1b-requal-tail`): launched 23:11Z, fleet
  `bench-2a7c427198d244a7`, complete true 23:24Z, `cleanup_verified: true`;
  minted receipt `57e07f75c95461fb5c4d8fbc98b4bafe37ae47ecb58931b39eff89813ac041cd`
  (generation 1797204014926935, image id 1937849582956621267, runtime
  `210a02d9c471…`). Spend 867.168 host-s = USD 0.792; cumulative **240.89**.
  Both campaign GOs patched with `patch-diag1.py`; the remainder GO needed
  `arguments.config.image` set from `""` to the base image path (the known
  gotcha), the native GO already carried it.
- Remainder (unit `fair-r1b-tail-rem`, 2 hosts, 6 cells, skip 30, ceiling
  1,612 cents): launched 23:24Z, fleet `bench-f099721ba59b4db2`. Admission:
  `36 cases, runnable 6, skipped 30, spent 240.89`.
- Native (unit `fair-r1b-tail-native`, 1 host, 42 cells, ceiling 1,612
  cents): launched 23:24Z, fleet `bench-d1a67f49e99e421f`. Admission:
  `42 cases, runnable 42, spent 240.89`.
Both run concurrently: lease registry holds 2 runs, three instances. Projected
cumulative after both: 240.89 + 16.12 + 16.12 = 273.13 at ceiling, inside the
390 stop and the week's 319,300-cent ledger. Both GOs back to DRAFT.

### R1b tail remainder: first cell refused by replay limits (0/6 cells)

Unit `fair-r1b-tail-rem`, fleet `bench-f099721ba59b4db2`, launched 23:24Z and
aborted 23:37Z on its first runnable cell (index 30,
`fair_nextreduced_mem_1-q6-replay-k4-c1-o1-r0-e02cc3c63e75e42e6030`).
`admission.log`: `kv-research: replay exceeds operation/key/byte limits`;
`results/receipt.json` error: `SafetyError: typed configuration admission
failed: configuration preflight failed (1)`. The case archive carries no
client run and no measurement, only host start/end and the initiator-failure
note, so the refusal happened at configuration admission.

Cause: the #341 resize raised `repetitions` 4096 -> 6144 but the emitted job
limits stayed `max_operations` 8,000,000, `max_keys` 8,000,000, `max_bytes`
16 GiB. `mainnet_replay.rs:217` multiplies operations, keys and bytes by
`repetitions`; at 6144 the key count is over 8M (entries = preload + members >
8e6/6144 = 1302), so admission refuses every resized replay cell. 0 of 6
cells ran.

Teardown: `cleanup_verified: true`, `cleanup_errors: []`, both instances
deleted (23:37:34Z / 23:37:37Z), no bench disk, no bench policy, lease registry
back to the single native run. Spend 918.130 host-s = USD 0.838; campaign
cumulative 240.89 + 0.838 = **USD 241.73**. Remainder GO DRAFT.

Fix needed in the emitter: scale `max_keys`/`max_operations` with
`repetitions` for replay cells (keys = entries x reps, ops = keys + reads), or
keep repetitions under the limit and lengthen the trace.

### R1b tail2: distributed replay remainder 6/6, clean

`launchR1bTail2` (revision `bd950c58`, package binary `ed966e627511…`,
manifest `abba5d89c978…`) fixes the replay admission limits. Requalification
(unit `fair-r1b-tail2-requal`, fleet `bench-e158e58428334f2b`) complete true
00:35Z, receipt `0effef2e7a6509ce…` (generation 1797208269883193), spend
891.588 host-s = USD 0.814. Both workload GOs pinned; the remainder GO again
needed `arguments.config.image` set from `""`.

Distributed replay window (unit `fair-r1b-tail2-02`, fleet
`bench-0ea049e60db545ac`, 2 hosts, 6 cells, skip 30, spent 242.54): launched
00:36Z, complete true 01:28Z. 6/6 cells completed, 0 failed, progress
`case_index` 35 completed; the six archives are k4 c1 r0-r2 and k4 c8 r0-r2,
all with `repetitions` 6144, all admitted and measured. Kernel logs both hosts
collected, all seven patterns 0. `lane_poll_unsupported_grants`: no lane
counter in replay cells (`kind=mainnet_replay`, grants None).
Teardown: `cleanup_verified: true`, `cleanup_errors: []`, instances deleted
01:27:44Z / 01:27:49Z, no bench disk, its policy gone; only the running native
window's instance/policy remain. Spend 6,055.830 host-s = USD 5.529.
Campaign cumulative 242.54 + 5.529 = **USD 248.07** of the 390 stop.
GO back to DRAFT.

### R1b tail2: window 4 end (36 cells) and native replay 6/6

Window 4 (`outR1bTail/04-fair_nextreduced_mem_native`, 1 host, fleet
`bench-d1a67f49e99e421f`, spent 240.89, package `bb95094d`/`ae355425…`)
ended 01:54Z exactly as predicted: 36 cells completed, then index 36
(`q6-replay-k4-c1-o1-native-r0`) failed with `SafetyError: typed configuration
admission failed` (the old 8,000,000-operation ceiling). 37 archives present
(36 good + the refused cell). Kernel log host 1 collected, all seven patterns
0. Spend 8,662.929 host-s = USD 7.910. The 36 non-replay native cells are
harvested.

Native replay remainder (`outR1bTail2/04-fair_nextreduced_mem_native`, 1 host,
fleet `bench-a88f5301df3140ef`, spent 248.07, package `bd950c58`/`ed966e62…`)
launched 01:38Z, complete true 01:58Z: 6/6 cells (k4 c1 and c8 native, r0-r2,
6144 reps), 0 failed, kernel log all seven patterns 0, no lane counter
(replay). `cleanup_verified: true`, instance deleted 01:57:22Z, no bench
disk/policy left. Spend 1,489.284 host-s = USD 1.360.
Campaign cumulative 248.07 + 7.910 + 1.360 = **USD 257.34** of the 390 stop.
Both GOs DRAFT.

### Parallel campaign: rehearsal 2/2 and W1 launched

Set `launch-parallel2` (checkout `/home/hybr1d/th/laptop/parallel-launch` at
`072cd33e`, package `package-parallel2`, binary `beb45bd6…`, features include
`valkey-rdma`, runtime/bin holds the Valkey trio). First set `launch-parallel`
was refused: no package roots, then symlinked roots
(`cloud_package.regular()` refuses symlinks), then a package without the Valkey
trio (`manual_campaign.py:1645`); ParallelHarness rebuilt with `valkey_rdma`
in the build spec and hard-linked the roots.

Rehearsal (unit `fair-par-rehearsal`, fleet `bench-4d5fd89e0860495a`, 2 hosts,
spent 248.07, ceiling 807 cents): launched 01:51Z, complete true 02:12Z, 2/2
cells, 0 failed, kernel logs all seven patterns 0, `cleanup_verified: true`,
no bench instance/disk/policy, lease empty. Spend 1,709.176 host-s = USD
1.561. It minted receipt `9364e2313ff7e6a5…` (generation 1797213554589511,
image id 1937849582956621267, runtime `d08…`). Campaign cumulative
257.34 + 1.561 = **USD 258.90**.

W1 (`02-fair_parallel_dist`, 6 hosts, 6 cases) pinned to that receipt
(`config.image` set from `""`), spent 258.90, admission
`6 cases, runnable 6, ceiling_cents 9668`, CHECK PASS, launched 02:15Z as unit
`fair-par-w1`. GO DRAFT.

### Parallel campaign: W1 6/6, W3 launched

W1 (`02-fair_parallel_dist`, 6 hosts, fleet `bench-362d805279bf4f1e`,
launched 02:15Z with spent 258.90, ceiling 9668 cents) finished 04:48Z:
complete true, 6/6 cells, 0 failed. Cells and host-4 windows: paper-dist-1024
02:24:46-03:45:33, paper-dist-65536 03:45:46-04:08:13, replay-k4-c8
04:08:28-04:14:46, replay-k4-c64 04:16:00-04:22:42, replay-k16-c8
04:23:54-04:29:52, replay-k16-c64 04:31:06-04:38:13.
Kernel: hosts 1-4 and 6 all seven patterns 0; host 5 (`…-4`) has io_error 2,
the loopback commissioning class: at 03:05:25 the guest connected the
`…p00000003-…-commission` namespace on 127.0.0.1:4427, removed the controller
5 ms later, and two queued async readahead pages on nvme2n10/nvme2n11 failed
with `block nvme2nX: no available path` and `Buffer I/O error … async page
read`. No `nvme_reset_or_timeout`, no `blk_update_request`, no measured
namespace. Recorded as a residual of the documented commissioning window (#329
class), accepted by the owner; not a case failure.
Lane poll: no lane counter in these cells (paper_case, mainnet_replay;
grants None), so the counter check is vacuous for W1.
Teardown: `cleanup_verified: true`, no bench instance/disk/policy, lease 0.
Spend 53,094.148 host-s = USD 48.480; cumulative 258.90 + 48.480 =
**USD 307.38**.

W3 (`03-fair_parallel_native48`, 1 host, 2 cases) pinned to the rehearsal
receipt, spent 307.38, admission `ceiling_cents 4834` (USD 48.34, the -48
rate, verified), CHECK PASS, launched 04:52Z as unit `fair-par-w3`, host
`bench-fb83ae7c09864c4d-0` RUNNING on `z4m-highmem-48`, spec
`fleet_memory_mib` 362,496 with `twin_page_cache_bytes` 375,809,638,400
(350 GiB + 4 GiB). GO DRAFT.

### Replay windows: cells complete, rows classified exploratory

Both replay windows (`outR1bTail2/02-fair_nextreduced_mem_1` distributed,
`outR1bTail2/04-fair_nextreduced_mem_native`) print `complete: true`, 6/6
cells, `failed_cases: []`, but their `results/receipt.json` says
`status: incomplete, error: null` with `monitoring_complete: true`. Cause is
`analysis_classifications`: all six cells in each window are `exploratory`
with reason `no reviewed qualified peak in the planned replay memory
admission` (source `replay_memory`). That is a review gap in the launch set,
not a failed measurement: the cells ran and produced archives. The rows must
be reported as exploratory, or the planned `replay_memory` peaks reviewed,
before they enter RESULTS as measured values.

### Parallel campaign: W3 (-48 native) 2/2, clean

W3 (`03-fair_parallel_native48`, unit `fair-par-w3`, fleet
`bench-fb83ae7c09864c4d`, parent run `bench-91e8dee36a854e50`, one
`z4m-highmem-48`, launched 04:52Z with spent 307.38, ceiling 4834 cents,
receipt `9364e231…`) finished complete true at 06:10:40Z, unit inactive
06:14:11Z. 2/2 cells, `failed_cases: []`, `receipt.json status completed`,
`monitoring_complete` true, `analysis_classifications` empty.

Cells and workloads (paper case = fill + reopen + 60 s rows, 30 s gaps):
- `PARN48-paper-native48-1024-r0` (fill 339.1 M entries at 753 k/s in 450 s):
  read-c1/c4/c16/c16-r2/c16-r3/c64/c64-r2/c64-r3/c256, mix50-c1/c16/c64,
  write-c1/c16/c64; 16 rows.
- `PARN48-paper-native48-65536-r0` (fill 5.47 M entries at 19.5 k/s in 280 s,
  335 GiB): read-c1/c16/c64/c256, mix50-c1/c16, write-c1/c64; 8 rows.
  Both row sets equal the emitted matrix; no cooldown by design (page cache
  stays warm), 60 s measured per row.

Kernel: launcher and final labels both host 1, all seven patterns 0
(`bad_page` 0, `bug` 0, `general_protection` 0, `internal_error` 0,
`io_error` 0, `nvme_reset_or_timeout` 0, `oops` 0). Case telemetry
`dmesg_error_lines` 1 is the boot line "Calibrating delay loop … preset
value" (false match on `reset`), not an I/O error.
`lane-poll-check.py`: both cases `kind=paper_case`, `grants=None`, so the
counter check is vacuous.
Teardown: `cleanup_verified: true`, `cleanup_errors: []`, instance deleted
06:13:33Z, no bench instance/disk/policy, lease registry `{"runs":{}}`.

Spend: 4,952.420 host-s at the -48 rate 9.861329919 USD/h = **USD 13.566**.
`spend-window.py` used to hardcode the -16 price (it printed 4.522 for this
-48 host). It now reads each instance's `--machine-type` and the rate from
`machine_nanodollars_per_host_hour` in the budget document; every earlier
(-16) window reproduces its logged figure.
Campaign cumulative 307.38 + 13.566 = **USD 320.95** of the 400 cap
(stop = cap).
W3 GO DRAFT.

### Parallel campaign: W2 (native -16, 10 cases) 10/10, campaign end

W2 (`04-fair_parallel_native`, unit `fair-par-w2`, fleet
`bench-8c06f4eee8294781`, parent run `bench-4a855995f8a04364`, one
`z4m-highmem-16`, launched 06:16:54Z with spent 320.946, ceiling 1612 cents,
receipt `9364e231…`) finished complete true: `phase complete` 08:04:42Z,
`controller-outcome` 08:02:42Z, unit inactive 08:07:57Z, hard deadline
10:16Z. 10/10 cells, `failed_cases: []`, `receipt status completed`,
`monitoring_complete` true, `analysis_classifications` empty (every row
measured).

Cells:
- `PARN-paper-native-1024-r0`: fill 338.9 M entries at 752 k/s in 450 s;
  read-c1/c4/c16/c16-r2/c16-r3/c64/c64-r2/c64-r3/c256, mix50-c1/c16/c64,
  write-c1/c16/c64; 15 rows, equal to the matrix.
- `PARN-paper-native-65536-r0`: fill 5.48 M entries at 19.6 k/s in 280 s;
  read-c1/c16/c64/c256, mix50-c1/c16, write-c1/c64; 8 rows, equal to the
  matrix.
- `PARRS-replay-k4-c8/c16/c32/c64` and `PARRS-replay-k16-c8/c16/c32/c64`:
  eight replay cells, each `receipt.json status completed, error null`; one
  archive per cell, 4,096 repetitions.

Kernel: launcher and final labels host 1, all seven patterns 0. No residual
class appeared on this host. `lane-poll-check.py`: all ten cases report
`grants=None` (paper_case / mainnet_replay), so the lane counter check is
vacuous.
Teardown: `cleanup_verified: true`, `cleanup_errors: []`, instance deleted
08:06:36Z, no bench instance/disk/policy, lease registry `{"runs":{}}`.

Spend: 6,581.964 host-s at 3.287109973 USD/h (-16) = **USD 6.010**.
Campaign cumulative 320.946 + 6.010 = **USD 326.96** of the 400 cap.
W2 GO DRAFT. With this window the parallel campaign's W1, W3 and W2 are all
complete; no campaign GCP resource remains (only the pre-existing
`skiplist-experiments`, TERMINATED, untouched).

### Parallel-pack set: rehearsal fails at reopen (packed WAL replay boundary)

Rehearsal `01-fair_parallelpack_rehearsal` (unit `fair-reh-pack`, launched
13:45:34Z, GO spent 326.96, ceiling 807 cents, fleet
`bench-7715a97a6e344e78`, parent run `bench-225c95302f404c22`, two
`z4m-highmem-16`; receipt `8f159405…`, binary `3179b12c…`, revision
`9cf195bd`) ENDED failed at 13:58:39Z. 1 of 2 cases ran: case 1
`PARREH-lifecycle-r0-3f87776ed23c3d7de22c` failed at cycle 1 of 3; case 2
`PARREH-digest-r0` never ran. `complete: false`, receipt
`SafetyError: failed cases exceed max_failed_cases`,
`remaining_work_seconds` 1497.7.

Cycle 0 (distributed open, fill, close) completed:
- Fill 5,040,000 entries × 64 B in 49.696 s = **101,418 writes/s**
  (client print 101.00K writes/s), p50 114 µs, p99 177 µs, p99.9 206 µs;
  `DISTRIBUTED_CLOSE_OK`.
- owner device (`bench-…-1` nvme0n1) sectors written 10,821,160 →
  13,007,704 = 2,186,544 sectors = 1,119,510,528 B =
  **3.47 owner-SSD bytes per value byte** (value bytes 322,560,000).
- coordinator device (`bench-…-0` nvme0n1) 4,612,280 → 6,738,640 =
  2,126,360 sectors = 1,088,696,320 B = 3.38 bytes per value byte.
- Owner page-cache residency `Cached` 903,412 → 904,460 kB (no reads in the
  case); coordinator `Cached` 1,512,532 → 4,666,700 kB.

Cycle 1 (reopen) failed immediately, before any write:
`distributed open: Tidehunter error: Io(Custom { kind: Other, error:
"replay source failed: owner replay page: Invalid(\"replay position is not a
frame boundary\")" })`, client status 1, no OOM, no leaked controllers.
The owner's replay page was rejected with `FRAME_BOUNDARY` from the WAL
replay scan (`replay_start_at_or_below` `wal_replay.rs:878`,
`replay_groups` `:951`; the owner logs no offset). Mechanism, hypothesis for
the pack owner to confirm: the stream front lies past the first fragment
(field bytes 1.21 GB > `fragment_bytes` 1,073,737,728), so the walk starts
at the fragment floor; under pack that floor can fall inside a 240 B frame,
`frame_missing_or_invalid` classifies the undecodable floor as absent, the
helper returns the floor, and the live-stream scan (`tolerate_from` None)
refuses it with `FRAME_BOUNDARY`. An alternative site is a mid-stream cursor
that is not a frame start. Confirmed facts only: pack is new on the
distributed reopen path (the fair-campaign pack pairs opened once), cycle 0
fill and close passed, and the reopen failed before any write. No code was
patched.

Kernel: launcher and case-failure labels, both hosts, all seven patterns 0
(`bad_page` 0, `bug` 0, `general_protection` 0, `internal_error` 0,
`io_error` 0, `nvme_reset_or_timeout` 0, `oops` 0); the one
`dmesg_error_lines` per host is the boot "Calibrating delay loop … preset
value" false match. `lane-poll-check.py`: both cases paper_case, `grants`
None, vacuous.

Teardown: `cleanup_verified: true`, `cleanup_errors: []`, instances deleted
13:57:13Z/13:57:19Z, placement policy deleted, no bench instance/disk/policy,
lease registry `{"runs":{},"version":2}`.

Spend: 1,153.773 host-s at 3.287109973 USD/h = **USD 1.053**. Cumulative
326.96 + 1.053 = **USD 328.01** of the 400 cap. All three pack GOs DRAFT; the
distributed and native windows were not launched. An `image-receipt.json`
was minted from the qualification evidence, but no `full-result.json` exists,
so nothing is pinnable from this rehearsal.

### Parallel-pack set (2): rehearsal 2/2 with the packed-replay fix

Set `/home/hybr1d/th/fc/launch-pack-final`, checkout
`/home/hybr1d/th/laptop/parallel-pack-final` detached at `3415ba0e`,
package `package-pack-final` (receipt `9b35a9a7…`, binary `f9bb3967…`),
tree `fd77c184…` (squash merge `b7876e4d` has the identical tree; no
reseal). Rehearsal `01-fair_parallelpack_rehearsal`, unit
`fair-reh-pack-final`, launched 22:17Z, fleet `bench-38a1108050064b9a`
(2× z4m-highmem-16, host 0 coordinator + client, host 1 owner), ENDED
complete true 22:36:03Z: 2/2 cells, `failed_cases: []`, receipt
`status completed`, `monitoring_complete` true, analysis_classifications
empty.

Cells:
- `PARREH-lifecycle-r0`: three cycles of open, fill 5,040,000 × 64 B,
  close; elapsed 60.0 / 130.1 / 195.1 s, all `clean_exit`. The reopen now
  replays the packed stream (about 20 s per reopen); the `9cf195bd`
  `FRAME_BOUNDARY` failure is gone. Case `fill_ops_per_second`
  **95,556.6**.
- `PARREH-digest-r0`: `digest_compare: true`, native and distributed
  answers equal.

Headline: owner device +3.3506 GB for 967.68 MB of values over the three
fills = **3.46 owner-SSD bytes per value byte** (device delta over three
write-only cycles, no read pass; agrees with the 240 B packed frame at 64 B,
3.75 per entry, minus page-tail rounding); coordinator device +2.1723 GB = 2.25 B/B; owner device reads 0.
Owner `Cached` 903,588 → 905,296 kB (0.86 GiB, flat, write-only case);
coordinator `Cached` 1,503,584 → 4,664,112 kB during the fills and 14.1 GB
peak in the digest case. Kernel launcher and both case labels, both hosts,
all seven patterns 0; lane poll vacuous (paper_case, grants None).
Teardown clean, no bench resource, lease `{"runs":{}}`.

Spend 1,781.797 host-s = **USD 1.627**; cumulative **USD 329.64**.

**Fill-rate rule: dist-16k dropped.** Modeled dist window 6,035.9 s +
2,700 s overhead = 2.4266 h (264 s room). The measured 95,556.6/s in place
of the 1 KiB plan rate 118,855/s gives 6,735.2 s = 2.6209 h; all three
fills at the measured rate gives 2.5944 h; break-even 1 KiB rate 108,833/s.
Main approved the drop; ParallelHarness re-emits with
`forced_drops ["dist-16k"]` (projects 2.1612 h, 2 cases, 12 workloads).
The 16 KiB distributed fill is therefore absent from the distributed
window by the fill-rate rule, not by a failure.

### Parallel-pack set 3 (8ec187f2): distributed aborts, native 2/2

Set `/home/hybr1d/th/fc/launch-pack-final3`, checkout
`/home/hybr1d/th/laptop/parallel-pack-8ec` detached at `8ec187f2`, package
`package-pack-8ec1` (receipt `720fee52…`, binary `ef8f7d97…`, tree
`ad4cb496…`). #353 makes `admit_window_budget` pass the spec's own drops to
`plan()`; that was verified offline before the reseal and CHECK PASS at
spent 329.64 for all three GOs.

**Distributed `02-fair_parallelpack_dist` (fleet `bench-4da0b12d8876484d`,
6 hosts, 5 owners, 23:04-23:53Z) FAILED**, 0 measured rows. Case 1
(`PPD-paper-dist-1024-pack-r0`, 1 KiB pack) filled 179,575,914 of
340,909,090 writes in 1,798 s = **99,870 writes/s** (5 owners), then at
~23:45:30 owner 3 (partition 3) began a graceful shutdown: client
`write core requires recovery; first causal failure: owner=Some(3) ...
stage=leased_adoption: owner closed the session: owner node is shutting
down` at sequence 180,033,286. The harness stopped the units at
23:47:26-31; owners 0,1,2,4 answered, owner 3 did not, so the case ended
`InfrastructureError: Tidehunter exact unit cleanup incomplete:
TimeoutError('terminal response missing before deadline; operation outcome
unknown')` and the campaign stopped on `max_failed_cases`. Kernel patterns
0; per-host kernel counts are `null` so they are not evidence. Owner 3's
journal is not in any artifact (its cell dir holds only case_telemetry and
tide_start, no tide_stop). Mechanism per Main: the listener sets its
shutdown flag when any session worker thread exits (`listener.rs:57-60,136`),
so a session worker on owner 3 exited; PackDiag is adding owner-log
collection. Teardown `cleanup_verified: true`, instances deleted
23:49:59-23:52:14Z, lease empty. Spend 16,444.730 host-s = **USD 15.015**.

**Native `03-fair_parallelpack_native` (fleet `bench-7fbc0a583b6f41ff`, one
host, 23:54:33Z-00:39:32Z) COMPLETE**, 2/2 cases, receipt `completed`,
kernel all 0, teardown clean, spend 2,596.068 host-s = **USD 2.370**.
Pinned to the distributed run's qualification receipt `e8e5954d…`
(runtime `73d686d1`, two evidence objects); no `full-result.json` existed
because that campaign failed, so the reference came from the run's
`state.json` `qualification_receipt`, which is the same object.

Rows (paper client, pack OFF, single host; ops/s, p50/p99/p999 µs):
| size | workload | ops/s | p50 | p99 | p999 |
|---|---|---|---|---|---|
| 4 KiB | read-c1 | 15,721 | 77 | 95 | 219 |
| 4 KiB | read-c16 | 239,978 | 79 | 112 | 154 |
| 4 KiB | read-c64 | 790,807 | 89 | 151 | 203 |
| 4 KiB | write-c64 | 265,661 | 173 | 1,236 | 3,047 |
| 4 KiB | mix50-c16 | 339,790 | 14 | 152 | 550 |
| 16 KiB | read-c1 | 13,587 | 86 | 105 | 117 |
| 16 KiB | read-c16 | 203,170 | 91 | 138 | 174 |
| 16 KiB | read-c64 | 480,896 | 136 | 330 | 492 |
| 16 KiB | write-c64 | 79,287 | 30 | 48,639 | 81,519 |
| 16 KiB | mix50-c16 | 133,338 | 28 | 187 | 25,679 |

Fill 265,251/s at 4 KiB and 74,411/s at 16 KiB; reopen 68.1 s and 12.6 s.
Owner (single host) page-cache residency 105.8-114.6 GiB at 4 KiB and
110.4-118.5 GiB at 16 KiB; owner hit ratio 0.00 at 4 KiB (360 GB dataset,
112 GiB cache) and 0.14-0.16 at 16 KiB; served bytes 0 and 28.5/75.9 GB.
Owner footprint: the per-row field `owner_footprint_bytes_per_value_byte`
is 1.012 (4 KiB) and 1.015 (16 KiB). The case-wide device deltas are 1.337
and 1.427 (477.63 GB written for 357.21 GB of values at 4 KiB; 512.73 GB for
359.30 GB at 16 KiB); they span fill, reopen, the write-c64 overwrite pass
and snapshots, so they are not the fill footprint and are not comparable
with the pack pairs' per-row figures. Device reads 1,568.7 GB and
933.5 GB.

**Launch-set defect: the runtime matrix ignored the drops.** Both windows'
`results/matrix.json` hold the undropped job list (dist 4 jobs:
1 KiB pack, 4 KiB pack, 16 KiB pack, 4 KiB pack-off; native 2 jobs: 4 KiB
and 16 KiB) and `_canonical(jobs) != spec.matrix_sha256` (verified with the
launch checkout). Consequences: the native window ran the 16 KiB case the
plan dropped (extra 2 rows beyond the plan, ~USD 0.9) and, had the
distributed window not aborted, it would have run the 16 KiB fill and the
4 KiB pack-off fill, defeating the `dist-16k` fill-rate drop and overrunning
the 2.5 h reservation. The rows above for 16 KiB are labelled extra.

Reports regenerated offline on the desktop with the merged code
(`cloud_campaign.report` -> `paper_campaign.report`):
`out-pack-final3/03-fair_parallelpack_native/results/paper-report.json` and
`comparison.csv` (10 rows), and the same pair for the distributed window
(0 rows, 4 planned, the abort recorded in `failures`). The tool writes no
files for paper windows, so the CSV is derived from its returned row set.

Final campaign spend: 329.64 + 15.015 + 2.370 = **USD 347.03** of the 400
cap. All three pack GOs DRAFT; no bench instance/disk/policy; lease
`{"runs":{}}`; `skiplist-experiments` TERMINATED and untouched.

### Trimmed 1 KiB pack window: refused at case admission

Set `/home/hybr1d/th/fc/launch-pack-trim` (checkout
`/home/hybr1d/th/laptop/parallel-pack-trim` at `473f2b3d`, package
`package-pack-trim` manifest `debeeade…`, binary `892749f2…`). The 02 GO
(one case, 1 KiB pack, 5 rows, ceiling USD 48.34, spent 347.03, CHECK PASS)
launched at 01:05:44Z as unit `fair-pack-dist-trim`, fleet
`bench-7362e5824e124514` (6 hosts, deadline 03:05Z).

The single case `PPD-paper-dist-1024-pack-r0-8274e77c9e54aa370b93` was
refused in the guest before any fill: `ValueError: fair cell differs from
the reviewed fair fleet` from `fair_campaign.admit_reviewed_case`
(`fair_campaign.py:2332`) via `cloud_campaign.validate_focused_job` ->
`active_owner_count` (`cloud_campaign.py:200`) and
`paper_campaign.run_case` (`:1897`). The campaign stopped at 01:23:01Z with
`SafetyError: failed cases exceed max_failed_cases`; guest receipt
`incomplete`, `monitoring_complete: true`, zero rows.

Cause: the trim changes the case's workload list and case id, but the
reviewed fleet in `parallel_pack_campaign` still holds the untrimmed cell,
so the reviewed-cell check refuses it. A trimmed window therefore needs a
reviewed cell in the profile (new selection/matrix, resealed) or an
`admit_reviewed_case` that admits the window's emitted spec - the same
family as the #353 fix, one layer deeper. No fill ran, so no I/O or engine
behaviour was exercised.

Teardown `cleanup_verified: true`; no bench instance/disk/policy; lease
`{"runs":{}}`; unit inactive; both remaining GOs DRAFT. Spend 4,635.869
host-s = **USD 4.233** (boot and headroom only); cumulative
347.03 + 4.233 = **USD 351.26** of 400.

### Trimmed 1 KiB pack distributed window: 1/1 complete

Set `/home/hybr1d/th/fc/launch-pack-trim2` (checkout
`/home/hybr1d/th/laptop/parallel-pack-trim2` at `7778b236`, package
`package-pack-trim2` manifest `5ec3d7ea…`, binary `e8240cba…`). Before
launching, the guest-side dry admission (`controller_matrix`, job count,
matrix digest, `validate_case_job` per job) passed on 02 and 03 with one
job each, and `op-window.sh spend/check` passed at spent 351.26 (ceiling
48.34, gate 399.60).

Window `02-fair_parallelpack_dist` (unit `fair-pack-dist-trim2`, fleet
`bench-8f8d01a5a17d46e9`, 6 hosts, 5 owners, 1 case, 2 h reservation,
01:39-03:03Z) COMPLETE 1/1: case
`PPD-paper-dist-1024-pack-r0-8274e77c9e54aa370b93` `status completed`,
receipt `completed`, `monitoring_complete: true`, analysis_classifications
empty, five rows, kernel launcher and case labels all seven patterns 0.
The runtime matrix carried one job (3 workloads plus 2 cache-off
workloads), so the previous matrix defect is gone.

Fill 340,909,090 × 1 KiB in 48.6 min = **117,330 writes/s** (5 owners);
reopen 1.95-2.01 s. Rows (ops/s, p50/p99/p999 µs, owner hit, coordinator
cache):
| workload | callers | ops/s | p50 | p99 | p999 | hit | coord cache |
|---|---|---|---|---|---|---|---|
| read-c16 | 16 | 323,219 | 45 | 82 | 114 | 1.00 | 1 GiB |
| read-c64 | 64 | 261,513 | 140 | 1,367 | 2,393 | 1.00 | 1 GiB |
| read-c16-cacheoff | 16 | 338,823 | 43 | 79 | 106 | 1.00 | off |
| read-c64-cacheoff | 64 | 267,800 | 132 | 1,386 | 2,458 | 1.00 | off |
| write-c64 | 64 | 231,930 | 257 | 574 | 905 | - | 1 GiB |

Owner footprint `owner_footprint_bytes_per_value_byte` is reported only on
write-c64 (1.159); it is null on the four read rows. Owner cache residency
417.76 GB on every row (5 owners at ~83.5 GB each, the 360 GB dataset
resident), with `owner_read_bytes` 0 and `owner_hit_ratio` 1.00: every read
is served from the owner page cache. Served bytes are the bytes each 60 s
row served: 19.86 / 16.07 GB with the coordinator cache on and 20.82 /
16.45 GB with it off. "Cache off" is the coordinator's 1 GiB explicit read
cache (coordinator_cache_bytes 1 GiB vs 0); the owner page cache is
unchanged. The c16 (+4.6%) and c64 (+2.4%) difference between off and on is
within a few percent and is not a measured effect: label it noise or
coordinator overhead.

Teardown `cleanup_verified: true`, no bench instance/disk/policy, lease
`{"runs":{}}`, all GOs DRAFT. Spend 28,248.691 host-s = **USD 25.793**.
Cumulative 351.26 + 25.793 = **USD 377.05** of 400. The 03 native GO was
not launched (399.60 + 10.08 would exceed the cap).

Report regenerated offline on the desktop with the 7778b236 tree
(`cloud_campaign.report`): `out-pack-trim2/02-fair_parallelpack_dist/results/paper-report.json`
and `comparison.csv` (5 rows).

### Parallel-pack-wide set (0e897d57): dist 3/3, native 3/3, complete

Set `/home/hybr1d/th/fc/launch-pack-wide` (checkout
`/home/hybr1d/th/laptop/parallel-pack-wide` detached at `0e897d57`, package
from merged PR #358, binary `e5ad3e29…`, manifest `7a776bdd…`, tree
`a968e0e4…`). Budget raised by the user to cap/stop USD 480; measured
cumulative before the set **USD 377.05**. Both GOs admitted through
`op-window.sh` (dist ceiling 84.59; native after pinning ceiling 8.07, gate
443.26 <= 480). Requalification was not needed: the dist window minted the
package-bound receipt `90570508…` (image `1937849582956621267`), and the
native GO was pinned to it before launch.

**Distributed window `01-fair_parallelpack_wide_dist`** (unit
`fair-pack-wide-dist`, fleet `bench-535fddd4be784a7c`, parent run
`bench-237babc8eefc4206`, 6 x z4m-highmem-16, 5 owners, pack ON, 3 cases,
07:55-10:55Z) COMPLETE 3/3, receipt `completed`, monitoring_complete true,
matrix 3 jobs. Fill rates (1 KiB / 4 KiB / 16 KiB): **116,299 / 91,744 /
66,307 writes/s** (client fill elapsed 2,998 / 986 / 355 s; raw fill phase
2,931 / 950 / 330 s); reopen **2.09 / 1.16 / 8.88 s**. 8 rows per fill.
Kernel logs: hosts 1-6 collected, all seven
patterns 0 on every host. Teardown `cleanup_verified: true`,
`cleanup_errors: []`, no bench instance/disk/policy, lease `{"runs":{}}`.
Spend 63,670.015 host-s = **USD 58.136**.

Rows for 1 KiB pack (ops/s, p50/p99/p999 µs):
| workload | callers | ops/s | p50 | p99 | p999 | owner hit | footprint B/B | reopen s |
|---|---|---|---|---|---|---|---|---|
| read-c16 | 16 | 318,310 | 46 | 82 | 116 | 1.00 | - | 2.06 |
| read-c8 | 8 | 200,678 | 38 | 50 | 143 | 1.00 | - | 2.05 |
| read-c4 | 4 | 102,934 | 37 | 50 | 156 | 1.00 | - | 2.07 |
| read-c1 | 1 | 26,882 | 33 | 132 | 490 | 1.00 | - | 2.06 |
| mix50-c8 | 8 | 119,754 | 54 | 207 | 377 | 1.00 | 1.182 | 2.03 |
| mix50-c16 | 16 | 156,235 | 79 | 313 | 501 | 0.99 | 1.176 | 14.77 |
| write-c8 | 8 | 99,937 | 74 | 156 | 260 | - | 1.176 | 30.45 |
| write-c16 | 16 | 146,849 | 103 | 209 | 317 | - | 1.171 | 50.50 |

Rows for 4 KiB pack:
| workload | callers | ops/s | p50 | p99 | p999 | owner hit | footprint B/B | reopen s |
|---|---|---|---|---|---|---|---|---|
| read-c16 | 16 | 295,887 | 48 | 85 | 116 | 1.00 | - | 1.24 |
| read-c8 | 8 | 182,100 | 40 | 53 | 150 | 1.00 | - | 1.21 |
| read-c4 | 4 | 93,859 | 39 | 50 | 162 | 1.00 | - | 1.22 |
| read-c1 | 1 | 24,642 | 36 | 134 | 496 | 1.00 | - | 1.23 |
| mix50-c8 | 8 | 105,616 | 61 | 177 | 287 | 1.00 | 1.046 | 1.24 |
| mix50-c16 | 16 | 140,926 | 86 | 333 | 548 | 1.00 | 1.045 | 13.89 |
| write-c8 | 8 | 78,384 | 92 | 211 | 338 | - | 1.045 | 31.20 |
| write-c16 | 16 | 116,461 | 126 | 275 | 410 | - | 1.043 | 49.28 |

Rows for 16 KiB pack:
| workload | callers | ops/s | p50 | p99 | p999 | owner hit | footprint B/B | reopen s |
|---|---|---|---|---|---|---|---|---|
| read-c16 | 16 | 247,605 | 53 | 91 | 127 | 1.00 | - | 8.92 |
| read-c8 | 8 | 147,576 | 46 | 60 | 163 | 1.00 | - | 8.84 |
| read-c4 | 4 | 77,080 | 44 | 56 | 173 | 1.00 | - | 8.76 |
| read-c1 | 1 | 19,644 | 40 | 147 | 527 | 1.00 | - | 8.96 |
| mix50-c8 | 8 | 83,200 | 70 | 247 | 406 | 1.00 | 1.012 | 8.89 |
| mix50-c16 | 16 | 105,126 | 108 | 426 | 906 | 0.92 | 1.012 | 24.94 |
| write-c8 | 8 | 57,379 | 119 | 296 | 482 | - | 1.011 | 46.09 |
| write-c16 | 16 | 80,716 | 180 | 418 | 661 | - | 1.011 | 69.60 |

**Native window `02-fair_parallelpack_wide_native`** (unit
`fair-pack-wide-native`, fleet `bench-a282e67524a84e35`, parent run
`bench-0fab611dcbd4445d`, 1 x z4m-highmem-16, pack OFF, 3 cases,
11:01-12:34Z) COMPLETE 3/3, receipt `completed`, monitoring_complete true,
matrix 3 jobs. Fill rates (1 KiB / 4 KiB / 16 KiB): **752,603 / 263,207 /
75,490 writes/s** (client fill elapsed 455 / 335 / 295 s; raw fill phase
452 / 331 / 290 s); reopen **70.81 / 67.36 / 11.54 s**. 8 rows per fill.
Kernel logs: host 1 collected, all seven
patterns 0. Teardown `cleanup_verified: true`, `cleanup_errors: []`, no
bench instance/disk/policy, lease `{"runs":{}}`. Spend 5,411.899 host-s =
**USD 4.942**.

Auth gap: the gcloud token expired between 11:39:38Z (last good progress
read) and 11:46:26Z (first blind watcher sample) while the 4 KiB rows were
running; the operator's own `gcloud storage cat` failed at 11:46:59Z. The
controller logged 9 `credential attempt failed; re-authenticate gcloud`
lines and stopped reaching cloud storage, but the guest kept running. Main
re-authenticated at 11:52Z; the same controller completed 3/3 normally and
tore down the host itself. No manual deletion was needed; the 4.942 spend
includes the whole lifetime, including the gap. The watcher's 11:46:26Z
`bench_inst=0` transition was the auth failure (empty `gcloud` output), not
a teardown.

In the row tables, `owner hit` is the report's `owner_hit_ratio` (defined as
1 - owner SSD read bytes / requested value bytes). Measured values are 0.00
on the native 1 KiB and 4 KiB rows and 0.15 on the native 16 KiB read rows,
shown as reported. `reopen s` is the report's per-row `reopen_seconds` (the
client's stamped open span); the case-level figure is quoted above each
table.

Rows for 1 KiB native (pack OFF):
| workload | callers | ops/s | p50 | p99 | p999 | owner hit | footprint B/B | reopen s |
|---|---|---|---|---|---|---|---|---|
| read-c16 | 16 | 223,810 | 78 | 158 | 665 | 0.00 | - | 61.52 |
| read-c8 | 8 | 111,519 | 78 | 269 | 1,092 | 0.00 | - | 68.84 |
| read-c4 | 4 | 57,945 | 78 | 220 | 786 | 0.00 | - | 69.05 |
| read-c1 | 1 | 15,312 | 77 | 97 | 965 | 0.00 | - | 68.53 |
| mix50-c8 | 8 | 215,556 | 6 | 125 | 329 | 0.00 | 1.150 | 70.72 |
| mix50-c16 | 16 | 377,264 | 7 | 144 | 713 | 0.00 | 1.109 | 77.34 |
| write-c8 | 8 | 714,137 | 8 | 22 | 217 | - | 1.064 | 89.99 |
| write-c16 | 16 | 668,826 | 13 | 97 | 741 | - | 1.078 | 141.75 |

Rows for 4 KiB native (pack OFF):
| workload | callers | ops/s | p50 | p99 | p999 | owner hit | footprint B/B | reopen s |
|---|---|---|---|---|---|---|---|---|
| read-c16 | 16 | 242,089 | 79 | 111 | 145 | 0.00 | - | 67.14 |
| read-c8 | 8 | 126,729 | 76 | 99 | 153 | 0.00 | - | 66.63 |
| read-c4 | 4 | 65,002 | 74 | 96 | 137 | 0.00 | - | 66.83 |
| read-c1 | 1 | 16,771 | 72 | 95 | 208 | 0.00 | - | 68.01 |
| mix50-c8 | 8 | 197,736 | 9 | 126 | 284 | 0.00 | 0.991 | 66.93 |
| mix50-c16 | 16 | 338,919 | 13 | 154 | 573 | 0.00 | 1.000 | 77.72 |
| write-c8 | 8 | 274,635 | 12 | 33 | 320 | - | 1.012 | 95.59 |
| write-c16 | 16 | 275,427 | 12 | 78 | 25,239 | - | 1.012 | 123.56 |

Rows for 16 KiB native (pack OFF):
| workload | callers | ops/s | p50 | p99 | p999 | owner hit | footprint B/B | reopen s |
|---|---|---|---|---|---|---|---|---|
| read-c16 | 16 | 201,435 | 91 | 138 | 176 | 0.15 | - | 11.20 |
| read-c8 | 8 | 105,009 | 88 | 117 | 157 | 0.15 | - | 11.23 |
| read-c4 | 4 | 53,346 | 86 | 108 | 148 | 0.15 | - | 11.24 |
| read-c1 | 1 | 13,665 | 84 | 104 | 111 | 0.15 | - | 11.25 |
| mix50-c8 | 8 | 121,192 | 28 | 173 | 338 | 0.12 | 1.014 | 11.17 |
| mix50-c16 | 16 | 128,813 | 28 | 222 | 32,783 | 0.00 | 1.017 | 30.06 |
| write-c8 | 8 | 79,528 | 25 | 51 | 33,063 | - | 1.015 | 58.70 |
| write-c16 | 16 | 77,859 | 25 | 164 | 44,335 | - | 1.015 | 83.44 |

Reports regenerated offline on the desktop with the 0e897d57 tree
(`cloud_campaign.report` -> `paper_campaign.report`):
`out-pack-wide/01-fair_parallelpack_wide_dist/results/{paper-report.json,comparison.csv}`
(24 rows, complete true) and
`out-pack-wide/02-fair_parallelpack_wide_native/results/{paper-report.json,comparison.csv}`
(24 rows, complete true).

Final campaign spend: 377.053 + 58.136 + 4.942 = **USD 440.13** of the 480
cap. Both GOs DRAFT; no bench instance/disk/policy; lease `{"runs":{}}`; no
`fair-*` unit active. The unrelated `fi-b14c-dev-1` instance/disk was not
touched.
