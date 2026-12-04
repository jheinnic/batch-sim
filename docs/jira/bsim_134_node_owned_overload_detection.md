# BSIM-134 — Node-owned overload detection and kill delivery

**Type:** Task | **Priority:** High | **Status:** To Do
**Epic:** BSIM-E25 (host-owned node behavior)
**Depends on:** BSIM-132, BSIM-133

**Description:**
Overload detection is a property of the host node, not of the schedulers. Today
`NodeModel.is_overloaded` is invoked from the job process at a single point (right
after preprocess entry), victim choice and replay handling live in `OverloadHandler`,
and K8S+ never calls it. Workhorse-phase memory excursions are never detected on any
scheduler.

Move detection and kill delivery to the node:

- After every RAM-changing transition (`add_job`, `update_phase`), the node tests
  whether instantaneous RAM exceeds physical RAM.
- The victim is the job whose transition pushed the node over.
- The kill takes effect immediately: running jobs wait on a kill event alongside their
  stage timeouts (the workhorse loop already waits on a per-slot `cpu_change_event`), so
  a victim does not keep consuming resources until its next checkpoint.
- The node reports "job killed" to the scheduler (`on_job_killed`); the scheduler
  decides replay using `max_retries` and `replay_delay_seconds`.

**Known consequence (accepted):** because the check runs after each individual
transition, a result can depend on the arbitrary order of same-timestamp events — for
example one job's RAM drop and another's rise at the same instant, with the rise
processed first. Bursts arrive at identical times, so this is likely to occur. Record
observed instances in the delta write-up.

**Acceptance Criteria:**
- Detection runs on every RAM-changing transition for Batch, K8S and K8S+ alike
- The victim is the triggering job; random-PREPROCESS and largest-slot selection are
  removed
- A killed job stops immediately, including mid-workhorse-stage, and its resources are
  released at the kill instant
- The scheduler receives `on_job_killed` and replays within existing `max_retries` /
  `replay_delay_seconds` semantics; `JOB_CRASH` and burst-collision events keep their
  current shape
- Invariant test: in a K8S+ run where every job's spike is guarded and steady-state
  memory stays at or below the request, no overload kill occurs. The invariant is
  scoped to that condition; runs with steady memory above the request are expected to
  be able to produce kills
- A write-up compares Batch, K8S and K8S+ against the BSIM-131 baselines, explaining
  each delta (new detection points, uniform eviction) and noting any same-timestamp
  ordering cases observed
