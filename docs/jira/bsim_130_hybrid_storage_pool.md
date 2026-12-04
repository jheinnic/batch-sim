# BSIM-130 — Hybrid pool + dedicated coexistence, threshold-selected per-job

**Type:** Task | **Priority:** Medium | **Status:** Done
**Epic:** BSIM-E24 (scheduler-managed storage volumes)
**Depends on:** BSIM-127, BSIM-128, BSIM-145 (declared workspace)

**Description:**
BSIM-128 made `pool` and `dedicated` mutually exclusive whole-scheduler strategies.
In practice, a workload mixes centroid types: frequent lightweight centroids whose
jobs consume little storage and benefit from the shared pool (no precious EBS slot
consumed per job), and heavyweight centroids that need their own scratch volume.
This story adds threshold-based coexistence so both strategies can be active
simultaneously on the same node.

A `dedicated_storage_threshold_gb` field on `StoragePoolConfig` activates a new
`HybridStoragePool` per node. At placement time, the scheduler computes
`use_dedicated = workspace_gb(job) >= threshold`, using the job's declared disk
workspace (BSIM-145). Both sides
of the `HybridStoragePool` share the node's `max_ebs_volumes` budget: pool-side
volumes (initial_volume_count, plus any expansions / open generations) plus
dedicated-volume slots are tracked jointly against the ceiling. A per-centroid
`storage_model_override: "pool" | "dedicated"` on `CentroidConfig` lets any
centroid opt in to or out of dedicated volumes regardless of its measured footprint,
with higher priority than the threshold.

**Implementation:**
- `StoragePoolConfig.dedicated_storage_threshold_gb: float | None` — activates hybrid
  mode when set; supersedes `model` field
- `CentroidConfig.storage_model_override: Literal["pool", "dedicated"] | None` — per-
  centroid override; propagated through event list metadata under
  `centroid_storage_override` and passed to all three schedulers at construction
- `JobSpec.workspace_gb` (BSIM-145) — declared disk need, set at sampling time in both
  Pareto and bin code paths; serialized through `JobArrivalEvent`
- `HybridStoragePool` — wraps a pool sub-object (NodeStoragePool or
  GenerationalStoragePool depending on scheduler) and a `DedicatedVolumePool`;
  dispatches per job via `_job_strategy[job_id]`; `has_room_for(ws, use_dedicated)`
  adjusts each sub-pool's effective ceiling by the other side's current slot count
- All three schedulers: `_strategy_for_job(job) → bool` encapsulates override →
  threshold logic; `use_dedicated` threaded through `_place_job` → `_best_fit_node`
  → `_batch_fits` / `_k8s_fits` → `pool.has_room_for` and `pool.job_start`
- `NodeStoragePool.close()` updated to accept optional `metrics` arg (ignored; matches
  the interface of GenerationalStoragePool.close / DedicatedVolumePool.close)

**Acceptance Criteria:**
- `storage.dedicated_storage_threshold_gb` activates `HybridStoragePool`
- `CentroidConfig.storage_model_override` overrides the threshold for a centroid
- `HybridStoragePool` correctly dispatches per-job; shared `max_ebs_volumes` budget:
  pool_slots + dedicated_slots ≤ ceiling, enforced bidirectionally
- A job using dedicated volumes is blocked when pool + dedicated slots = max_ebs_volumes,
  even if the pool has room for more pool jobs (and vice versa)
- `storage_cost_usd` sums both sub-pool costs correctly
- 31 unit and integration tests; 211 total tests pass (0 regressions)
