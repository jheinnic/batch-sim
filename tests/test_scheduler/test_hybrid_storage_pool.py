"""BSIM-130: hybrid pool+dedicated coexistence, threshold-selected per-job.

HybridStoragePool dispatches each job to either the shared pool or a per-job
dedicated volume based on a use_dedicated flag determined by the scheduler from
the job's declared workspace_gb vs the configured threshold (with optional per-
centroid override). Both sides share the node's max_ebs_volumes budget.
"""
from __future__ import annotations
import simpy
import pytest

from batch_sim.core.schemas import (
    StoragePoolConfig, StorageModel, InstanceTypeConfig, InstanceFamily,
    InstanceRegistryConfig, BatchConfig, K8SConfig,
    CentroidConfig,
)
from batch_sim.scheduler.storage_pool import (
    HybridStoragePool, NodeStoragePool, GenerationalStoragePool,
    DedicatedVolumePool, make_storage_pool,
)
from batch_sim.metrics.collector import MetricsCollector
from batch_sim.registry.instance_registry import InstanceRegistry
from batch_sim.scheduler.batch_scheduler import BatchScheduler
from batch_sim.scheduler.k8s_scheduler import K8SScheduler
from batch_sim.generator.job_spec import JobSpec, PhaseProfile


def _instance(max_ebs_volumes: int = 6) -> InstanceTypeConfig:
    return InstanceTypeConfig(name="r7i.4xlarge", family=InstanceFamily.MEMORY,
                               ram_gb=128, vcpu=16, hourly_price_usd=1.0,
                               max_ebs_volumes=max_ebs_volumes)


def _config(**kwargs) -> StoragePoolConfig:
    defaults = dict(initial_volume_count=2, volume_size_gb=1000.0,
                    expansion_trigger_pct=0.80, ebs_price_per_gb_hour=0.0001096)
    defaults.update(kwargs)
    return StoragePoolConfig(**defaults)


def _metrics() -> MetricsCollector:
    return MetricsCollector()


# ---------------------------------------------------------------------------
# Schema: new fields
# ---------------------------------------------------------------------------

class TestSchemaNewFields:
    def test_storage_pool_config_accepts_threshold(self):
        cfg = _config(dedicated_storage_threshold_gb=50.0)
        assert cfg.dedicated_storage_threshold_gb == 50.0

    def test_storage_pool_config_threshold_defaults_none(self):
        assert _config().dedicated_storage_threshold_gb is None

    def test_centroid_config_accepts_storage_model_override(self):
        c = CentroidConfig(
            id="c1", label="Test", arrival_rate_per_hour=1.0,
            workhorse_cpu_stages=[100.0, 10.0], io_wait_fraction=0.2,
            workhorse_hard_vcpu=[4],
            download_gb=1.0, upload_gb=1.0, pareto_alpha=1.5,
            preprocess_duration_seconds=10.0,
            preprocess_memory_exponent_a=1.0, preprocess_memory_exponent_b=1.0,
            storage_model_override="dedicated",
        )
        assert c.storage_model_override == "dedicated"

    def test_centroid_config_storage_model_override_defaults_none(self):
        c = CentroidConfig(
            id="c1", label="Test", arrival_rate_per_hour=1.0,
            workhorse_cpu_stages=[100.0, 10.0], io_wait_fraction=0.2,
            workhorse_hard_vcpu=[4],
            download_gb=1.0, upload_gb=1.0, pareto_alpha=1.5,
            preprocess_duration_seconds=10.0,
            preprocess_memory_exponent_a=1.0, preprocess_memory_exponent_b=1.0,
        )
        assert c.storage_model_override is None

    def test_centroid_config_rejects_unknown_override(self):
        with pytest.raises(ValueError):
            CentroidConfig(
                id="c1", label="Test", arrival_rate_per_hour=1.0,
                workhorse_cpu_stages=[100.0, 10.0], io_wait_fraction=0.2,
                workhorse_hard_vcpu=[4],
                download_gb=1.0, upload_gb=1.0, pareto_alpha=1.5,
                preprocess_duration_seconds=10.0,
                preprocess_memory_exponent_a=1.0, preprocess_memory_exponent_b=1.0,
                storage_model_override="generational",
            )


# ---------------------------------------------------------------------------
# make_storage_pool factory: hybrid mode
# ---------------------------------------------------------------------------

class TestMakeStoragePoolHybridMode:
    def test_threshold_set_returns_hybrid_with_node_pool(self):
        cfg = _config(dedicated_storage_threshold_gb=50.0)
        pool = make_storage_pool("n1", cfg, _instance(), 0.0, default_cls=NodeStoragePool)
        assert isinstance(pool, HybridStoragePool)
        assert isinstance(pool._pool, NodeStoragePool)
        assert isinstance(pool._dedicated, DedicatedVolumePool)

    def test_threshold_set_returns_hybrid_with_generational_pool(self):
        cfg = _config(dedicated_storage_threshold_gb=50.0)
        pool = make_storage_pool("n1", cfg, _instance(), 0.0,
                                  default_cls=GenerationalStoragePool)
        assert isinstance(pool, HybridStoragePool)
        assert isinstance(pool._pool, GenerationalStoragePool)

    def test_no_threshold_returns_non_hybrid(self):
        pool = make_storage_pool("n1", _config(), _instance(), 0.0,
                                  default_cls=NodeStoragePool)
        assert isinstance(pool, NodeStoragePool)

    def test_dedicated_model_without_threshold_still_returns_dedicated(self):
        cfg = _config(model="dedicated")
        pool = make_storage_pool("n1", cfg, _instance(), 0.0, default_cls=NodeStoragePool)
        assert isinstance(pool, DedicatedVolumePool)


# ---------------------------------------------------------------------------
# HybridStoragePool unit behavior
# ---------------------------------------------------------------------------

class TestHybridStoragePoolBasicDispatch:
    def _pool(self, max_ebs=6) -> HybridStoragePool:
        cfg = _config(dedicated_storage_threshold_gb=50.0, initial_volume_count=2,
                      volume_size_gb=1000.0)
        return HybridStoragePool(node_id="n1", config=cfg, instance=_instance(max_ebs),
                                  open_time=0.0, pool_cls=NodeStoragePool)

    def test_pool_job_recorded_in_pool_side(self):
        pool = self._pool()
        m = _metrics()
        pool.job_start(0.0, "j1", 100.0, m, use_dedicated=False)
        assert pool._pool.pool_committed_gb == 100.0
        assert "j1" not in pool._dedicated._active

    def test_dedicated_job_recorded_in_dedicated_side(self):
        pool = self._pool()
        m = _metrics()
        pool.job_start(0.0, "j1", 200.0, m, use_dedicated=True)
        assert "j1" in pool._dedicated._active
        assert pool._pool.pool_committed_gb == 0.0

    def test_strategy_tracked_so_exit_routes_correctly(self):
        pool = self._pool()
        m = _metrics()
        pool.job_start(0.0, "pool_job", 100.0, m, use_dedicated=False)
        pool.job_start(0.0, "ded_job", 200.0, m, use_dedicated=True)
        pool.job_exit(1.0, "ded_job", 200.0, m)
        pool.job_exit(2.0, "pool_job", 100.0, m)
        # Both exited; costs accrued on correct sides
        assert pool._pool.pool_committed_gb == 0.0
        assert len(pool._dedicated._active) == 0

    def test_cost_sums_both_sides(self):
        cfg = _config(dedicated_storage_threshold_gb=50.0, ebs_price_per_gb_hour=0.0001096)
        pool = HybridStoragePool(node_id="n1", config=cfg, instance=_instance(6),
                                  open_time=0.0, pool_cls=NodeStoragePool)
        m = _metrics()
        pool.job_start(0.0, "pool_job", 100.0, m, use_dedicated=False)
        pool.job_start(0.0, "ded_job", 200.0, m, use_dedicated=True)
        pool.close(3600.0, m)
        # Pool cost: capacity-based (pool_capacity_gb for its full lifetime)
        # Dedicated cost: per-job (200 GB x 1h)
        ded_cost = 200.0 * 1.0 * 0.0001096
        pool_cost = pool._pool.storage_cost_usd
        assert abs(pool.storage_cost_usd - (pool_cost + ded_cost)) < 1e-9


# ---------------------------------------------------------------------------
# Shared max_ebs_volumes budget: pool + dedicated slots must not exceed ceiling
# ---------------------------------------------------------------------------

class TestHybridSharedSlotBudget:
    """max_ebs_volumes=4, initial_volume_count=2 → 2 pool slots pre-allocated,
    2 remaining for dedicated jobs (or 0 if pool has expanded to fill them)."""

    def _pool(self) -> HybridStoragePool:
        cfg = _config(dedicated_storage_threshold_gb=50.0, initial_volume_count=2,
                      volume_size_gb=1000.0, expansion_trigger_pct=0.80)
        return HybridStoragePool(node_id="n1", config=cfg,
                                  instance=_instance(max_ebs_volumes=4),
                                  open_time=0.0, pool_cls=NodeStoragePool)

    def test_dedicated_room_reduced_by_pool_slots(self):
        pool = self._pool()
        # Pool side occupies 2 of 4 slots; 2 dedicated slots remain
        m = _metrics()
        assert pool.has_room_for(100.0, use_dedicated=True)   # 1st dedicated: 2+1=3 ≤ 4
        pool.job_start(0.0, "d1", 100.0, m, use_dedicated=True)
        assert pool.has_room_for(100.0, use_dedicated=True)   # 2nd dedicated: 2+2=4 ≤ 4
        pool.job_start(0.0, "d2", 100.0, m, use_dedicated=True)
        assert not pool.has_room_for(100.0, use_dedicated=True)  # 3rd: 2+3=5 > 4

    def test_pool_room_reduced_by_dedicated_slots(self):
        pool = self._pool()
        m = _metrics()
        # Occupy 2 dedicated slots → pool can now only use 2 volumes max (already at 2)
        pool.job_start(0.0, "d1", 1.0, m, use_dedicated=True)
        pool.job_start(0.0, "d2", 1.0, m, use_dedicated=True)
        # Pool has 2 slots but effective_max is now 4-2=2 (same as current); no expansion room
        # Committed 0, trigger = 80% × 2000 = 1600 GB — still room below trigger
        assert pool.has_room_for(500.0, use_dedicated=False)
        # Commit up to near trigger
        pool.job_start(0.0, "p1", 1500.0, m, use_dedicated=False)
        # Would need to expand, but effective_max==attached_volumes (both = 2) → no room
        assert not pool.has_room_for(500.0, use_dedicated=False)

    def test_dedicated_slot_freed_restores_room(self):
        pool = self._pool()
        m = _metrics()
        pool.job_start(0.0, "d1", 1.0, m, use_dedicated=True)
        pool.job_start(0.0, "d2", 1.0, m, use_dedicated=True)
        assert not pool.has_room_for(1.0, use_dedicated=True)
        pool.job_exit(1.0, "d1", 1.0, m)
        assert pool.has_room_for(1.0, use_dedicated=True)

    def test_close_closes_both_sides(self):
        pool = self._pool()
        m = _metrics()
        pool.job_start(0.0, "d1", 100.0, m, use_dedicated=True)
        pool.job_start(0.0, "p1", 200.0, m, use_dedicated=False)
        pool.close(3600.0, m)
        # dedicated side cleared
        assert len(pool._dedicated._active) == 0
        # pool side closed
        assert pool._pool._close_time == 3600.0

    def test_capacity_and_committed_sums_both_sides(self):
        pool = self._pool()
        m = _metrics()
        pool.job_start(0.0, "p1", 300.0, m, use_dedicated=False)
        pool.job_start(0.0, "d1", 150.0, m, use_dedicated=True)
        # pool committed = 300, dedicated capacity = 150
        assert pool.pool_committed_gb == 300.0 + 150.0

    def test_announce_delegates_to_pool_not_dedicated(self):
        pool = self._pool()
        m = _metrics()
        # Should not raise; dedicated announce is a no-op
        pool.announce(0.0, m)


# ---------------------------------------------------------------------------
# GenerationalStoragePool as the pool side
# ---------------------------------------------------------------------------

class TestHybridWithGenerationalPool:
    def _pool(self, max_ebs=8) -> HybridStoragePool:
        # initial_volume_count=2, max_ebs=8 → max 4 open gens
        cfg = _config(dedicated_storage_threshold_gb=50.0, initial_volume_count=2,
                      volume_size_gb=1000.0, expansion_trigger_pct=0.80)
        return HybridStoragePool(node_id="n1", config=cfg,
                                  instance=_instance(max_ebs),
                                  open_time=0.0, pool_cls=GenerationalStoragePool)

    def test_pool_side_uses_generational_pool(self):
        pool = self._pool()
        assert isinstance(pool._pool, GenerationalStoragePool)

    def test_dedicated_reduces_gen_ceiling(self):
        pool = self._pool(max_ebs=4)  # max 2 open gens with initial_volume_count=2
        m = _metrics()
        # Take 2 dedicated slots → effective gen max = (4-2)//2 = 1
        pool.job_start(0.0, "d1", 1.0, m, use_dedicated=True)
        pool.job_start(0.0, "d2", 1.0, m, use_dedicated=True)
        # Gen 0: commit up to trigger to force a new-gen check
        pool.job_start(0.0, "p1", 1400.0, m, use_dedicated=False)  # gen0 at 70%, no push
        # 1400+300 > 1600 → would need gen1, but effective_max=2 ded_slots=2 → eff=2//2=1 open gen
        assert not pool.has_room_for(300.0, use_dedicated=False)


# ---------------------------------------------------------------------------
# Scheduler integration: _strategy_for_job and wiring
# ---------------------------------------------------------------------------

def _registry(max_ebs_volumes=4) -> InstanceRegistry:
    return InstanceRegistry(InstanceRegistryConfig(instance_types=[
        InstanceTypeConfig(name="r7i.2xlarge", family=InstanceFamily.MEMORY,
                           ram_gb=64, vcpu=8, hourly_price_usd=0.5,
                           max_ebs_volumes=max_ebs_volumes)]))


def _job(centroid_id: str, workspace: float) -> JobSpec:
    profile = PhaseProfile(download_duration_s=1.0, preprocess_peak_ram_gb=4.0,
                           workhorse_declared_vcpu=2)
    return JobSpec(centroid_id=centroid_id, profile=profile,
                   workspace_gb=workspace)


class TestStrategyForJob:
    """_strategy_for_job on BatchScheduler (same logic in all three schedulers)."""

    def _sched(self, threshold=None, model="pool", override=None):
        cfg = BatchConfig(warmup_delay_seconds=1.0,
                          storage=_config(dedicated_storage_threshold_gb=threshold,
                                          model=model))
        return BatchScheduler(cfg=cfg, registry=_registry(), metrics=MetricsCollector(),
                              centroid_storage_override=override or {})

    def test_no_threshold_pool_model_returns_false(self):
        sched = self._sched(threshold=None, model="pool")
        assert sched._strategy_for_job(_job("c1", 999.0)) is False

    def test_no_threshold_dedicated_model_returns_true(self):
        sched = self._sched(threshold=None, model="dedicated")
        assert sched._strategy_for_job(_job("c1", 0.0)) is True

    def test_threshold_below_footprint_returns_true(self):
        sched = self._sched(threshold=50.0)
        assert sched._strategy_for_job(_job("c1", 60.0)) is True

    def test_threshold_above_footprint_returns_false(self):
        sched = self._sched(threshold=50.0)
        assert sched._strategy_for_job(_job("c1", 30.0)) is False

    def test_threshold_exactly_at_footprint_returns_true(self):
        sched = self._sched(threshold=50.0)
        assert sched._strategy_for_job(_job("c1", 50.0)) is True

    def test_centroid_override_dedicated_wins_over_threshold(self):
        sched = self._sched(threshold=100.0, override={"c1": "dedicated"})
        # footprint=10 < threshold=100 would normally → pool, but override=dedicated wins
        assert sched._strategy_for_job(_job("c1", 10.0)) is True

    def test_centroid_override_pool_wins_over_threshold(self):
        sched = self._sched(threshold=5.0, override={"c1": "pool"})
        # footprint=100 >= threshold=5 would normally → dedicated, but override=pool wins
        assert sched._strategy_for_job(_job("c1", 100.0)) is False

    def test_override_for_other_centroid_does_not_affect_this_one(self):
        sched = self._sched(threshold=50.0, override={"c2": "dedicated"})
        # c1 has no override; footprint=10 < 50 → pool
        assert sched._strategy_for_job(_job("c1", 10.0)) is False


class TestSchedulerConstructsHybridPool:
    def test_batch_uses_hybrid_pool_when_threshold_set(self):
        reg = _registry(max_ebs_volumes=4)
        cfg = BatchConfig(warmup_delay_seconds=1.0,
                          storage=_config(dedicated_storage_threshold_gb=50.0))
        env = simpy.Environment()
        sched = BatchScheduler(cfg=cfg, registry=reg, metrics=MetricsCollector())
        sched._env = env
        env.process(sched._launch_node(env, reg.get_by_name("r7i.2xlarge")))
        env.run(until=cfg.warmup_delay_seconds + 0.01)
        node_id = next(iter(sched._nodes))
        assert isinstance(sched._storage_pools[node_id], HybridStoragePool)
        assert isinstance(sched._storage_pools[node_id]._pool, NodeStoragePool)

    def test_k8s_uses_hybrid_pool_with_generational_pool_side(self):
        reg = _registry(max_ebs_volumes=4)
        cfg = K8SConfig(os_overhead_gb=0.0, warmup_delay_seconds=1.0,
                        storage=_config(dedicated_storage_threshold_gb=50.0))
        env = simpy.Environment()
        sched = K8SScheduler(cfg=cfg, registry=reg, metrics=MetricsCollector(),
                             centroid_peak_rams=[], rng=None)
        sched._env = env
        env.process(sched._launch_node(env, reg.get_by_name("r7i.2xlarge")))
        env.run(until=cfg.warmup_delay_seconds + 0.01)
        node_id = next(iter(sched._nodes))
        assert isinstance(sched._storage_pools[node_id], HybridStoragePool)
        assert isinstance(sched._storage_pools[node_id]._pool, GenerationalStoragePool)
