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
