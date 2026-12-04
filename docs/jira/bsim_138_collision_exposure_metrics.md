# BSIM-138 — Collision-exposure metrics

**Type:** Task | **Priority:** Medium | **Status:** To Do
**Epic:** BSIM-E26 (provisioning efficiency and memory-profile fidelity)
**Depends on:** BSIM-134

**Description:**
Realized outcomes are reported (`JOB_CRASH`, `crash_count`, `pool_crash_count`) but not
exposure. When sweeping soft limits downward, packing density rises and the chance of
coincident high phases grows; exposure measures show the cliff before crashes begin and
distinguish "no crashes because there was room" from "no crashes by luck".

**Acceptance Criteria:**
- Per node and aggregated: peak instantaneous total RAM ÷ physical RAM
- Node-time spent above configurable fractions of physical RAM (default 80%, 90%, 100%)
- A near-miss count: transitions that left the node above a configurable fraction
  (default 95%) without exceeding physical RAM
- Reported in the scorecard alongside the crash counts, for all three schedulers
- Computed from the node's own transition stream (BSIM-134), not from the 60-second
  utilization samples, so brief excursions are not missed
- New test: a run with a known coincident-peak pattern yields the expected exposure
  values
