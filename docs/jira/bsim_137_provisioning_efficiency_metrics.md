# BSIM-137 — Provisioning-efficiency metrics in the scorecard

**Type:** Task | **Priority:** High | **Status:** To Do
**Epic:** BSIM-E26 (provisioning efficiency and memory-profile fidelity)
**Depends on:** BSIM-132

**Description:**
E12 (BSIM-61–63) defines and charts fleet-level ratios — reserved/allocated,
used/allocated, used/reserved, and the burst-form ratios — sampled every 60 s, but the
scorecard reports cost and not utilization, and nothing reports efficiency per job or
per centroid. The question this story answers is: how much of what a job was
provisioned did it actually use? For Batch that is the hard reservation held for the
whole run; for K8S and K8S+ it is the request plus access to burst headroom.

**Acceptance Criteria:**
- Per job and aggregated per centroid, for every scheduler: peak non-spike RAM ÷
  request, time-weighted RAM ÷ request, and peak RAM ÷ hard limit, with distribution
  statistics
- Fleet-level used/reserved and reserved/allocated (mean and percentiles over the run)
  appear in the scorecard for all three schedulers, using the E12 definitions
- Batch and K8S figures use the same formulas against their respective reservation
  definitions, documented so the comparison is like-for-like
- The same numbers can be produced for a calibration run against observed telemetry
  (min/avg/max samples) so simulated and measured efficiency can be compared
- Existing utilization charts continue to work and read from the same underlying data
