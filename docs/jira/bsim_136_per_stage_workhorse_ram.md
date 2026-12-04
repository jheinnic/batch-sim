# BSIM-136 — Per-stage workhorse RAM profile

**Type:** Task | **Priority:** High | **Status:** To Do
**Epic:** BSIM-E26 (provisioning efficiency and memory-profile fidelity)
**Depends on:** BSIM-134

**Description:**
The workhorse phase holds a single RAM value (`workhorse_ram_gb`) across all stages.
Real jobs spend large fractions of their run well below their steady-state maximum. In
the Batch telemetry that motivated this epic, long jobs showed roughly 45% of their
time at the high memory level and short jobs 60–75%.

Allow a centroid to declare workhorse RAM per stage (or per parallel/serial stage
pair), per bin, drawn the same way existing actual-memory ranges are drawn. The
lifecycle updates the node's RAM at each stage boundary, so jobs on a node can enter
their high phases at coincident or staggered times. With BSIM-134 in place, coincident
high phases that exceed physical RAM produce kills.

Without this, lowering a soft limit below the steady maximum only yields deterministic
over-subscription, not the probabilistic coincidence it models in reality.

**Acceptance Criteria:**
- A new optional centroid field declares per-bin, per-stage workhorse RAM ranges;
  validation requires one entry per stage (or pair) and `0 < lo < hi`
- Absent the field, behavior is identical to today's constant `workhorse_ram_gb`
- The lifecycle updates node RAM at every stage boundary; the utilization sampler and
  node timelines reflect the stepped profile
- The request (soft limit) is unchanged by the profile; a profile whose high stage
  exceeds the request is permitted and is the intended way to model drift above it
- New test: two jobs with staggered versus coincident high stages on one node produce
  no kill versus a kill, respectively, when their sum exceeds physical RAM only in the
  coincident case
- Config reference documents the field and its relationship to the soft limit
