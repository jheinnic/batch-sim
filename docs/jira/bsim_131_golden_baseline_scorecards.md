# BSIM-131 — Golden baseline scorecards before the refactor

**Type:** Task | **Priority:** Highest | **Status:** To Do
**Epic:** BSIM-E25 (host-owned node behavior)
**Depends on:** BSIM-145 (storage sizing must be fixed before baselines are taken)

**Description:**
BSIM-E25 deliberately changes behavior: overload is detected on every RAM transition
for every scheduler, and the K8S+ job process is replaced. There is no legacy
detection flag, so the only way to tell intended deltas from regressions is a recorded
baseline taken before any E25 code changes merge. This story captures that baseline.

**Acceptance Criteria:**
- Fixed-seed runs of Batch, K8S and K8S+ against at least one reference workload
  pairing (e.g. the jch centroid and scheduler configs) are recorded as committed
  fixtures
- Each fixture records: total cost and its compute/storage split, completed-job count,
  `crash_count` and `pool_crash_count`, retry statistics, and queue-wait statistics,
  per scheduler and per centroid
- A script or test regenerates the same quantities and diffs them against the fixtures,
  with a stated tolerance for float noise
- Baselines are captured from a commit that contains none of BSIM-132 through
  BSIM-135 or BSIM-143, and that commit hash is recorded in the fixture metadata
- The diff output is readable enough to paste into the BSIM-134 write-up of behavior
  deltas
