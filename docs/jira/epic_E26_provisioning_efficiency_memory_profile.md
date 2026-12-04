# BSIM-E26 — Provisioning Efficiency & Memory-Profile Fidelity

This epic exists because of a calibration exercise: deriving K8S settings from one
20-minute slice of AWS Batch telemetry (21 jobs, 1-minute min/avg/max samples of CPU
and memory against an 8 vCPU / 48 GiB reservation). It exposed three gaps in what the
simulator can express and report.

**1. Memory over a job's run is a constant.** The workhorse phase holds one RAM value
(`workhorse_ram_gb`) for every stage. The telemetry shows jobs spending a large
fraction of their run well below their steady-state maximum. K8S has a hard limit used
as the high-water marker and a single soft limit (request); the request cannot vary
over time, so it must be at least the maximum steady-state memory observed outside a
spike. What time variation does buy is serendipity: other jobs can drift above their
requests while a neighbor is in its low phase. But every reduction of the request below
the steady maximum packs more jobs per node, and with no synchronization between jobs
nothing prevents their high phases from coinciding. The simulator can express neither
the low/high pattern nor the coincidence risk.

**2. Provisioning efficiency is reported only at fleet level.** E12 reports
reserved/allocated, used/allocated and used/reserved over time, but only to charts, not
the scorecard, and nothing reports per-job or per-centroid efficiency (peak non-spike
use against request, time-weighted use against request, peak against the hard limit).

**3. Collision exposure is invisible.** Crashes are reported as realized outcomes
only. A soft-limit sweep needs exposure measures that show the cliff before crashes
begin.

## Out of scope

- Node-owned overload detection and the unified lifecycle (BSIM-E25, a prerequisite).
- Changing K8S OOM victim policy.
- Admission-time memory overcommit policies; this epic measures their effects, it does
  not add them.

## Done at the epic level

- A centroid can declare time-varying workhorse memory and the simulator replays it
  stage by stage.
- The scorecard reports fleet utilization ratios and per-centroid provisioning
  efficiency for all three schedulers.
- Collision exposure is reported next to realized crashes.

## Dependencies

- BSIM-E25 (BSIM-134 in particular: overload must be detected on every transition for
  workhorse-phase coincidences to matter).
- BSIM-E12 (existing utilization definitions, reused).

## Stories

- [BSIM-136 — Per-stage workhorse RAM profile](bsim_136_per_stage_workhorse_ram.md)
- [BSIM-137 — Provisioning-efficiency metrics in the scorecard](bsim_137_provisioning_efficiency_metrics.md)
- [BSIM-138 — Collision-exposure metrics](bsim_138_collision_exposure_metrics.md)
