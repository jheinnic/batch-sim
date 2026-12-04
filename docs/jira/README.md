# Jira Ticket Directory — Batch Compute Simulation

## Epic Structure

| Epic | Title | Tickets |
|------|-------|---------|
| BSIM-E1 | Project Scaffold & Tooling | BSIM-1 – BSIM-4, BSIM-96 |
| BSIM-E2 | Workload Generator | BSIM-5 – BSIM-10, BSIM-67 |
| BSIM-E3 | Simulation Core | BSIM-11 – BSIM-16 |
| BSIM-E4 | Instance Registry | BSIM-17 – BSIM-19 |
| BSIM-E5 | AWS Batch Scheduler | BSIM-20 – BSIM-24, BSIM-98 |
| BSIM-E6 | K8S / OKD Scheduler | BSIM-25 – BSIM-30, BSIM-97 |
| BSIM-E7 | Metrics & Reporting | BSIM-31 – BSIM-36 |
| BSIM-E8 | Experiment Runner | BSIM-37 – BSIM-41 |
| BSIM-E9 | Presentation | BSIM-42 – BSIM-44 |
| BSIM-E14 | Workload Generator Overhaul | BSIM-74 – BSIM-78, BSIM-140 – BSIM-142 |
| BSIM-E15 | Chart & Analysis Improvements | BSIM-79 – BSIM-82, BSIM-95, BSIM-99 |
| BSIM-E16 | Time-Based Scheduling Policy | BSIM-83 – BSIM-85, BSIM-124 |
| BSIM-E17 | K8S+ Multi-Pool Redesign | BSIM-86 – BSIM-90 |
| BSIM-E18 | Storage Provisioning Cost Model | BSIM-91 – BSIM-94 |
| BSIM-E19 | K8S Queue Fidelity | BSIM-100 – BSIM-103 |
| BSIM-E20 | Multi-Tier Boost Provisioning | BSIM-104 – BSIM-108, BSIM-113, BSIM-122, BSIM-125 |
| BSIM-E21 | Per-Scheduler Config Schemas | BSIM-109 – BSIM-112, BSIM-114 – BSIM-115, BSIM-123 |
| BSIM-E22 | Retire Advantage-Ratio Experiments | BSIM-116 – BSIM-117 |
| BSIM-E23 | Declarative Experiment Orchestration | BSIM-118 – BSIM-121 |
| BSIM-E24 | Scheduler-Managed Job-Provisioned Storage Volumes | BSIM-126 – BSIM-130, BSIM-145 |
| BSIM-E25 | Host-Owned Node Behavior & Unified Job Lifecycle | BSIM-131 – BSIM-135, BSIM-143 |
| BSIM-E26 | Provisioning Efficiency & Memory-Profile Fidelity | BSIM-136 – BSIM-138 |

## Files

- [BSIM-E1: Scaffold](epic_E1_scaffold.md)
- [BSIM-E2: Workload Generator](epic_E2_generator.md)
- [BSIM-E3: Simulation Core](epic_E3_core.md)
- [BSIM-E4: Instance Registry](epic_E4_registry.md)
- [BSIM-E5: AWS Batch Scheduler](epic_E5_batch.md)
- [BSIM-E6: K8S / OKD Scheduler](epic_E6_k8s.md)
- [BSIM-E7: Metrics & Reporting](epic_E7_metrics.md)
- [BSIM-E8: Experiment Runner](epic_E8_experiments.md)
- [BSIM-E9: Presentation](epic_E9_presentation.md)
- [BSIM-E14: Workload Generator Overhaul](epic_E14_workload_generator_overhaul.md)
- [BSIM-E15: Chart & Analysis Improvements](epic_E15_chart_analysis_improvements.md)
- [BSIM-E16: Time-Based Scheduling Policy](epic_E16_time_based_scheduling_policy.md)
- [BSIM-E17: K8S+ Multi-Pool Redesign](epic_E17_k8s_plus_multipool_redesign.md)
- [BSIM-E18: Storage Provisioning Cost Model](epic_E18_storage_cost_model.md)
- [BSIM-E19: K8S Queue Fidelity](epic_E19_k8s_queue_fidelity.md)
- [BSIM-E20: Multi-Tier Boost Provisioning](epic_E20_multi_tier_boost_provisioning.md)
- [BSIM-E21: Per-Scheduler Config Schemas](epic_E21_scheduler_config_composition.md)
- [BSIM-E22: Retire Advantage-Ratio Experiments](epic_E22_retire_advantage_ratio_experiments.md)
- [BSIM-E23: Declarative Experiment Orchestration](epic_E23_experiment_orchestration.md)
- [BSIM-E24: Scheduler-Managed Job-Provisioned Storage Volumes](epic_E24_scheduler_managed_storage_volumes.md)
- [BSIM-E25: Host-Owned Node Behavior & Unified Job Lifecycle](epic_E25_host_owned_node_behavior.md)
- [BSIM-E26: Provisioning Efficiency & Memory-Profile Fidelity](epic_E26_provisioning_efficiency_memory_profile.md)

## Standalone stories

Stories live in their own `bsim_<n>_<slug>.md` files; epic files reference them. Older
stories still sit as `## BSIM-N` sections inside their epic files until BSIM-144
migrates them. Records marked "reconstructed" were written after the fact from commit
history.

- [BSIM-66 — Per-stage I/O wait fractions](bsim_66_per_stage_io_wait.md)
- [BSIM-67 — Per-centroid Pareto multiplier clamp bounds](bsim_67_pareto_multiplier_clamp_bounds.md) (reconstructed; E2)
- [BSIM-68 — Burst arrival model](bsim_68_burst_arrivals.md)
- [BSIM-97 — K8S instance selection and overflow provisioning fix](bsim_97_k8s_instance_selection_overflow_fix.md) (reconstructed; E6)
- [BSIM-98 — Batch scheduler overflow provisioning](bsim_98_batch_overflow_provisioning.md) (reconstructed; E5)
- [BSIM-99 — Node timeline chart fixes](bsim_99_timeline_chart_fixes.md) (reconstructed; E15)
- [BSIM-125 — Download-slot throttle for K8S+](bsim_125_download_slot_throttle.md) (reconstructed; E20; retired by BSIM-143)
- BSIM-130, BSIM-145: see [BSIM-E24](epic_E24_scheduler_managed_storage_volumes.md)
- BSIM-131 – BSIM-135, BSIM-143: see [BSIM-E25](epic_E25_host_owned_node_behavior.md)
- BSIM-136 – BSIM-138: see [BSIM-E26](epic_E26_provisioning_efficiency_memory_profile.md)
- [BSIM-139 — Jira ledger reconciliation](bsim_139_jira_ledger_reconciliation.md)
- [BSIM-144 — Migrate existing epic stories to per-story files](bsim_144_migrate_stories_to_per_story_files.md)
