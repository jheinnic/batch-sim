# BSIM-E25 — Host-Owned Node Behavior & Unified Job Lifecycle

The three schedulers (Batch, K8S, K8S+) are meant to differ in placement policy and,
for K8S+, in one extra per-node feature: the burst-guard daemon that provides a
critical section around known memory-burst intervals. Everything that happens to a job
*after* it lands on a node (its phases, its resource consumption, whether the node
runs out of memory) is host behavior and should be implemented once, by the
simulation components all three schedulers share.

The code does not follow that split today:

- **Two job lifecycles.** `run_job_process` (engine.py) serves Batch and K8S;
  K8S+ has its own near-copy, `run_job_process_plus`. They differ in more than the
  burst gating: the K8S+ copy also carries the download-slot throttle, never calls the
  overload handler, and has none of the eviction checks the shared version has.
- **Scheduler-owned node features.** The burst pool is held by the K8S+ scheduler
  (`_burst_pools`, keyed by node id) rather than by the node it protects.
- **Overload detection is half on the node.** `NodeModel.is_overloaded` exists, but
  the check is invoked from the job process at exactly one point (right after
  preprocess entry), and victim selection plus replay-queue handling live in
  `OverloadHandler`, outside the node. K8S+ never calls it, so the docstring claim
  "No crash possible" is untested.
- **CPU contention runs through scheduler hooks.** The shared lifecycle calls back
  into `scheduler.cpu_boost(...)`, with separate Batch and K8S solver variants.

Consequence: scheduler comparisons can differ for reasons unrelated to the policies
being compared (eviction handling, detection timing), and workhorse-phase memory
excursions are never detected on any scheduler.

## Target design

- **Schedulers** own placement, admission, tiers, queues and node provisioning. They
  tell the simulation which job landed on which node, and receive callbacks
  (job completed, job killed). Retry/replay policy stays with the scheduler
  (`max_retries`, `replay_delay_seconds`).
- **Nodes** own overload detection, OOM-kill victim choice, CPU contention, and an
  optional burst guard (the K8S+ DaemonSet). Batch and K8S nodes simply have no guard.
- **One lifecycle** runs the phases for all schedulers. K8S+ differs by data: its
  nodes carry a guard and its jobs flag their spike phase as guarded.

## Design decisions (settled in the brainstorm)

| Question | Decision |
|----------|----------|
| Kill timing | Immediate: the victim waits on a kill event alongside its stage timeout, so it dies at once even mid-workhorse |
| Detection cadence | Checked after every RAM-changing transition (`add_job` / `update_phase`). Known consequence: results can depend on the arbitrary ordering of same-timestamp events (e.g. one job's RAM drop and another's rise at the same instant); accepted, and documented in BSIM-134 |
| Victim selection | The job whose transition pushed the node over its physical RAM (replaces today's random-PREPROCESS-else-largest rule) |
| Retry ownership | The node reports "job killed"; the scheduler decides replay |
| Behavior-change policy | Baselines only (BSIM-131): no legacy detection flag; deltas versus baseline are documented |
| Node features moved | Burst pool moves to the node. The download throttle (BSIM-125) is retired rather than moved (BSIM-143). The storage pool stays scheduler-owned — Batch and K8S legitimately use different pool classes, and it is mid-change in E24 |

## Out of scope

- Placement and admission logic (`_k8s_fits`, `min_spike` checks, tiers, queues),
  node launch and cost logic, workload generation.
- Moving the storage pool onto the node (candidate follow-on once E24 settles).
- Changing OOM victim policy beyond the rule above (e.g. K8S-style OOM scoring).

## Done at the epic level

- A single job lifecycle runs all three schedulers; `run_job_process_plus` is gone.
- The burst guard is a node feature that only K8S+ nodes carry.
- Overload detection, victim selection and kill delivery are node-owned and run on
  every RAM transition, for every scheduler.
- Behavior deltas versus the pre-refactor baselines are recorded.

## Dependencies

- The uncommitted E24 (storage volumes) work touches the same scheduler files. It
  should land or be shelved before BSIM-132 begins.
- Related: BSIM-E12 (utilization metrics), BSIM-E17 / BSIM-E20 (K8S+ burst pool).
- Followed by BSIM-E26 (per-stage memory profile and efficiency metrics), which
  relies on node-owned detection.

## Stories

- [BSIM-131 — Golden baseline scorecards before the refactor](bsim_131_golden_baseline_scorecards.md)
- [BSIM-143 — Retire the download-slot throttle](bsim_143_retire_download_throttle.md)
- [BSIM-132 — Single job lifecycle for all schedulers](bsim_132_unified_job_lifecycle.md)
- [BSIM-133 — Node-owned optional burst guard](bsim_133_node_owned_burst_guard.md)
- [BSIM-134 — Node-owned overload detection and kill delivery](bsim_134_node_owned_overload_detection.md)
- [BSIM-135 — Node-owned CPU contention policy](bsim_135_node_owned_cpu_contention.md)
