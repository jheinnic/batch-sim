# BSIM-145 — Declared disk workspace, independent of preprocess RAM

**Type:** Bug | **Priority:** High | **Status:** Done
**Epic:** BSIM-E24 (scheduler-managed storage volumes)
**Depends on:** BSIM-91 – BSIM-94 (E18, storage model)

**Description:**
E18 derived each job's storage workspace from its preprocess peak RAM so that no new
schema fields were needed. Disk need and memory need are separate properties: one kind
of preprocessing derives data and holds more on disk than in memory, another filters it
and does the reverse. The derivation drove volume size, admission, pool expansion and
storage cost on all three schedulers.

Workspace is now declared per centroid (`workspace_gb`) or per bin
(`bin_workspace_gb`), and is required whenever the paired scheduler config has a
`storage` block. The BSIM-130 hybrid threshold compares the same declared value, so
selection and sizing measure one quantity.

**Acceptance Criteria:**
- `workspace_gb()` returns the declared value and never derives it from RAM
- Running a storage-enabled scheduler with an undeclared centroid fails before the
  simulation starts, naming the centroids
- A workspace smaller than `max(download, upload)` is a validation error, checked per
  bin; one smaller than `download + upload` is a warning
- On the Pareto path, workspace scales with the download multiplier and never falls
  below the job's larger transfer; declaring it does not change the random stream
- The value survives an event-list save/load round trip
- Schedulers without a `storage` block need no declaration

**Open item:** the `jch_centroids_*` configs carry placeholder values equal to
download + upload, marked `PLACEHOLDER (BSIM-145)`. The `jch` configs are working
examples that do not yet track real workloads.

**Effect on `jch_centroids_v01` (seed 42, storage cost in USD), measured with the `jch`
scheduler configs as committed with BSIM-130:**

| Scheduler | Sized from RAM | Placeholder (download + upload) |
|-----------|----------------|---------------------------------|
| Batch | 5.41 | 7.13 |
| K8S | 17.13 | 28.20 |
| K8S+ | 7.23 | 10.03 |

Storage figures quoted before this change (the E24 framing, the BSIM-128 commit
message) were computed from RAM-based sizing. Saved event lists must be regenerated.
