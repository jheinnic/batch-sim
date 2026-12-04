# BSIM-99 — Node timeline chart fixes

**Type:** Bug | **Priority:** Low | **Status:** Done (reconstructed record)
**Related epic:** BSIM-E15 (chart and analysis improvements)

> Reconstructed from commit `58bb2fc` (2026-06-14, PR #12), shared with
> [BSIM-98](bsim_98_batch_overflow_provisioning.md). The commit has no body; assigning
> the chart fixes to 99 is an inference from the title ("Batch overflow provisioning +
> chart fixes") and should be confirmed.

**Description:**
Changes to `scripts/generate_node_timelines.py` (about 557 lines changed in the commit,
mostly this file), including rework of `run_and_extract`, `_draw_node_row` and
`_build_usage_series`.

**Acceptance Criteria (inferred):**
- Node timeline charts render for both Batch and K8S runs after the overflow
  provisioning change
