# BSIM-132 — Single job lifecycle for all schedulers

**Type:** Task | **Priority:** Highest | **Status:** To Do
**Epic:** BSIM-E25 (host-owned node behavior)
**Depends on:** BSIM-131 (baselines), BSIM-143 (retire download throttle)

**Description:**
`run_job_process` (engine.py, used by Batch and K8S) and `run_job_process_plus`
(k8s_plus_scheduler.py) are near-duplicates of the download, preprocess, workhorse and
upload sequence. They have already drifted: the K8S+ copy has no eviction checks and
never calls the overload handler. Replace them with one lifecycle in the shared engine.

K8S+ differences become data, not a separate code path: whether the job's preprocess
spike is guarded (see BSIM-133) and which node features exist. Schedulers keep placing
jobs and receiving completion callbacks; they no longer own a copy of the phase
sequence.

**Acceptance Criteria:**
- Exactly one job lifecycle generator exists; `run_job_process_plus` is removed
- Batch, K8S and K8S+ all start jobs through it, and every scheduler's jobs honor
  eviction/cancellation uniformly
- The guarded-spike behavior is selected by job and node data, with no scheduler type
  checks inside the lifecycle
- With BSIM-133/134 not yet applied, results match the BSIM-131 baselines (this story
  is a pure restructuring apart from uniform eviction handling; any delta is explained
  in the PR)
- Phase-transition and metrics events are emitted identically for all schedulers
