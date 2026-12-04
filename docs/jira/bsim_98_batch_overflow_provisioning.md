# BSIM-98 — Batch scheduler overflow provisioning

**Type:** Bug | **Priority:** Medium | **Status:** Done (reconstructed record)
**Related epic:** BSIM-E5 (AWS Batch scheduler)

> Reconstructed from commit `58bb2fc` (2026-06-14, PR #12), titled "BSIM-98/99: Batch
> overflow provisioning + chart fixes". The commit message has no body and does not
> say which half is 98 and which is 99. Assigning overflow provisioning to 98 and the
> chart fixes to [BSIM-99](bsim_99_timeline_chart_fixes.md) is an inference from the
> title order and should be confirmed.

**Description:**
Adds `BatchScheduler._select_instance_for_overflow` and related changes in
`batch_sim/scheduler/batch_scheduler.py` (63 lines changed) so that jobs which do not fit
existing nodes cause an appropriate instance to be provisioned.

**Acceptance Criteria (inferred):**
- Overflow jobs trigger an instance selection for the overflow set instead of being
  stranded
