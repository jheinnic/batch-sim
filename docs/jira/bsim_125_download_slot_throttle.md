# BSIM-125 — Count-based download-slot admission throttle for K8S+

**Type:** Task (experiment) | **Priority:** Medium | **Status:** Done — capability retired by [BSIM-143](bsim_143_retire_download_throttle.md) (reconstructed record)
**Related epic:** BSIM-E20 (multi-tier boost provisioning)

> Reconstructed from commits `776c7af` and `7048d63` (2026-06-27, PR #36). No ticket
> existed when the work was done.

**Description:**
Added an opt-in, default-disabled, per-node concurrency throttle on the
download-through-bootstrap pipeline (`download_slots` in the K8S+ scheduler config),
separate from the GB-scaled burst pool. A job acquires a slot before downloading and
holds it through Phase 2 (preprocess), releasing it together with the burst-pool
reservation. The slot models "has unconsumed downloaded data resident", not just "is
transferring".

**Motivation:** test whether throttling download/bootstrap concurrency would reduce
K8S+'s storage cost, which is driven by generational thin-pool overlap.

**Findings (from the commit message):**
- At tight settings the throttle increased total wait time about six times with no
  storage benefit; this phase is not where the pool overlap comes from, since workhorse
  and upload run unthrottled and are the larger driver
- At loose settings it converged to baseline
- It was kept as a tested, off-by-default capability for cases where download/bootstrap
  concurrency limits are themselves the thing being modeled

**Files:** `batch_sim/core/schemas.py`, `batch_sim/scheduler/k8s_plus_scheduler.py`,
`tests/test_scheduler/test_download_pool.py`.

**Outcome:** retired in BSIM-143, because the experiment's hypothesis did not hold and
the feature complicates unification of the job lifecycle in BSIM-132.
