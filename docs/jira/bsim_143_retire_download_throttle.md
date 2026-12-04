# BSIM-143 — Retire the download-slot throttle

**Type:** Task | **Priority:** High | **Status:** To Do
**Epic:** BSIM-E25 (host-owned node behavior)
**Depends on:** BSIM-131 (baselines)

**Description:**
BSIM-125 added an opt-in, default-disabled, per-node cap (`download_slots`) on how many
jobs may be in the download-through-bootstrap window at once. Its own sweep found it
did not achieve its purpose: at tight settings it raised total wait about six times
with no storage benefit, and at loose settings it converged to baseline (see
[BSIM-125](bsim_125_download_slot_throttle.md)). It is K8S+-only, was never ticketed,
and it complicates the lifecycle unification in BSIM-132, which would otherwise have to
carry an extra scheduler-supplied gate.

Remove it before BSIM-132 so the unified lifecycle needs no such extension point.

**Acceptance Criteria:**
- The `download_slots` field, `_download_pools`, the `download_pool` parameter of the
  K8S+ job process, and `tests/test_scheduler/test_download_pool.py` are removed
- A scheduler config that still sets `download_slots` fails validation with a message
  naming this story, rather than being silently ignored
- K8S+ results with `download_slots` unset are unchanged against the BSIM-131 baseline
- Config reference and any sample configs no longer mention the field
- BSIM-125's record is updated to say the capability was retired by this story
