# BSIM-135 — Node-owned CPU contention policy

**Type:** Task | **Priority:** Medium | **Status:** To Do
**Epic:** BSIM-E25 (host-owned node behavior)
**Depends on:** BSIM-132

**Description:**
CPU contention is a host property, but the shared lifecycle reaches it through
`scheduler.cpu_boost(env, node, metrics)`, with separate Batch and K8S solver variants
(`run_cpu_boost_batch`, `run_cpu_boost_k8s`) selected by the scheduler class. The
Batch-versus-K8S difference is a legitimate platform CPU-sharing policy, which belongs
to the simulated node, not to the scheduler.

Give the node a contention policy object, chosen by platform configuration, that
recomputes allocations on phase transitions. Remove the `cpu_boost` hook from the
scheduler interface.

**Acceptance Criteria:**
- The node owns the CPU contention policy; schedulers no longer expose or call
  `cpu_boost`
- Batch nodes use the Batch policy and K8S/K8S+ nodes use the K8S policy, selected from
  configuration with no scheduler-type conditionals in the lifecycle
- Results match the BSIM-131 baselines apart from deltas already explained by
  BSIM-134
- `test_cpu_boost_solver.py` and `test_cpu_boost_batch.py` pass without change to their
  expectations
- `CPU_WASTE` and effective-vCPU events are emitted as before
