# BSIM-97 — K8S scheduler instance selection and overflow provisioning fix

**Type:** Bug | **Priority:** Medium | **Status:** Done (reconstructed record)
**Related epic:** BSIM-E6 (K8S / OKD scheduler)

> Reconstructed from commit `3ed6da9` (2026-06-14, PR #11). The commit message says only
> "Fixes K8S instance selection and overflow provisioning"; the details below come from
> the diff stat and signatures, not from a written description, and should be corrected
> by anyone who remembers the intent.

**Description:**
A change to `batch_sim/scheduler/k8s_scheduler.py` (107 insertions, 63 deletions, one
file) correcting how the K8S scheduler selects an instance type and provisions overflow
capacity when queued jobs do not fit existing nodes. The diff also adds type annotations
throughout the scheduler (constructor, `_setup`, policy and drain helpers).

**Acceptance Criteria (inferred):**
- Overflow jobs trigger provisioning of an appropriate instance rather than being
  stranded
- No other file changes were required
