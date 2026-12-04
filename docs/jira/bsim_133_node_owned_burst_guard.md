# BSIM-133 — Node-owned optional burst guard

**Type:** Task | **Priority:** High | **Status:** To Do
**Epic:** BSIM-E25 (host-owned node behavior)
**Depends on:** BSIM-132

**Description:**
The simulated DaemonSet that serializes memory bursts is `NodeBurstPool`, but it is
stored on the K8S+ scheduler (`_burst_pools`, keyed by node id). Make it an optional
feature of the simulated host: `NodeModel` carries a burst guard or none. Batch and K8S
nodes have none; K8S+ nodes are created with one sized from the tier's fixed spike
reservation (BSIM-122 semantics unchanged).

A job whose spike phase is flagged guarded acquires its burst size (spike peak minus
request) from the node's guard before entering preprocess and releases it afterwards.
Unguarded jobs, and guarded jobs on nodes without a guard, spike without protection.

**Acceptance Criteria:**
- `NodeModel` exposes an optional burst guard; the K8S+ scheduler configures it at node
  launch but no longer holds a per-node pool registry
- The unified lifecycle uses the node's guard when present and the job flags its spike
  as guarded; there are no scheduler-type conditionals
- K8S+ results are unchanged against the BSIM-131 baselines (guard capacity, burst
  size and queueing order identical)
- `tests/test_scheduler/test_burst_pool.py` passes with the pool reached through the
  node; a new test shows a flagged job on a guard-less node is not serialized
- Metrics for guard wait (`semaphore_wait` phase transitions) are still emitted
