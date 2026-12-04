# BSIM-67 — Per-centroid Pareto multiplier clamp bounds

**Type:** Enhancement | **Priority:** Medium | **Status:** Done (reconstructed record)
**Related epic:** BSIM-E2 (workload generator)

> Reconstructed from commit `c1723ea` (2026-05-12). No ticket existed when the work
> was done.

**Description:**
Adds two optional `CentroidConfig` fields controlling the clamp applied to every Pareto
draw for that centroid, replacing the previously hardcoded `np.clip(multiplier, 0.25,
4.0)`:

- `pareto_multiplier_min` (default 0.25, must be in (0, 1))
- `pareto_multiplier_max` (default 4.0, must be > 1)

Use cases: tight bounds (e.g. 0.5–2×) for a centroid near its nominal values; wide
bounds (e.g. 0.1–8×) to stress heavy-tail behavior; defaults reproduce prior behavior.
`_pareto_multiplier()` takes `min_mult` / `max_mult` keyword arguments and `sample_job()`
passes every draw through a local closure so all draws for a job use consistent bounds.

**Files:** `batch_sim/core/schemas.py`, `batch_sim/generator/sampler.py`.

**Acceptance Criteria (as evidenced by the commit):**
- Defaults reproduce the previous 0.25–4.0 clamp
- Min must be in (0, 1) and max must be > 1
- Commit reports 28/28 tests passing at the time
