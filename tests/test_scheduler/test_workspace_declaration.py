"""BSIM-145: disk workspace is declared, independent of RAM and transfer size."""
from __future__ import annotations
import warnings

import pytest

from batch_sim.core.schemas import CentroidConfig, SimulationConfig, StoragePoolConfig
from batch_sim.experiment_runner import run_one
from batch_sim.generator.event_list import build_event_list, load_event_list, save_event_list


def _centroid(**kwargs) -> CentroidConfig:
    fields = dict(id="c1", label="C1", arrival_rate_per_hour=20.0,
                  workhorse_cpu_stages=[60.0, 10.0], workhorse_hard_vcpu=[4],
                  io_wait_fraction=0.2, download_gb=2.0, upload_gb=1.0, pareto_alpha=2.0,
                  preprocess_duration_seconds=10.0,
                  preprocess_memory_exponent_a=1.0, preprocess_memory_exponent_b=1.0)
    fields.update(kwargs)
    return CentroidConfig(**fields)


def _binned(**kwargs) -> CentroidConfig:
    return _centroid(centroid_bin_weights=[1.0, 1.0], bin_download_gb=[2.0, 4.0],
                     bin_preloader_hard_limit_gb=[8.0, 16.0], **kwargs)


def _events(centroid: CentroidConfig):
    return build_event_list(SimulationConfig(
        horizon_seconds=1800.0, cool_off_seconds=1800.0, random_seed=7,
        network_bandwidth_mbps=500.0, centroids=[centroid]))


class TestSampling:
    def test_bin_value_is_taken_as_declared(self):
        for e in _events(_binned(bin_workspace_gb=[300.0, 5.0])).events:
            assert e.workspace_gb == [300.0, 5.0][e.bin_idx]

    def test_bin_mode_falls_back_to_centroid_value(self):
        assert {e.workspace_gb for e in _events(_binned(workspace_gb=42.0)).events} == {42.0}

    def test_undeclared_stays_none(self):
        assert {e.workspace_gb for e in _events(_binned()).events} == {None}

    def test_pareto_path_scales_with_download_multiplier(self):
        for e in _events(_centroid(workspace_gb=50.0)).events:
            download_gb = e.download_duration_s * 0.5  # 500 mbps
            assert e.workspace_gb == pytest.approx(50.0 * download_gb / 2.0)

    def test_declaring_workspace_does_not_change_the_random_stream(self):
        plain = _events(_centroid()).events
        declared = _events(_centroid(workspace_gb=50.0)).events
        assert [e.upload_duration_s for e in plain] == [e.upload_duration_s for e in declared]

    def test_bin_array_length_is_validated(self):
        with pytest.raises(ValueError, match="bin_workspace_gb"):
            _binned(bin_workspace_gb=[1.0])

    def test_survives_event_list_round_trip(self, tmp_path):
        events = _events(_binned(bin_workspace_gb=[300.0, 5.0]))
        path = tmp_path / "events.json"
        save_event_list(events, path)
        assert ([e.workspace_gb for e in load_event_list(path).events]
                == [e.workspace_gb for e in events.events])


class TestTransferConstraint:
    def test_below_larger_transfer_is_rejected(self):
        with pytest.raises(ValueError, match="at least the larger"):
            _centroid(workspace_gb=1.9)   # download 2, upload 1

    def test_between_larger_transfer_and_sum_warns(self):
        with pytest.warns(UserWarning, match="less than download"):
            _centroid(workspace_gb=2.5)

    def test_at_least_the_sum_is_silent(self):
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            _centroid(workspace_gb=3.0)

    def test_each_bin_is_checked(self):
        with pytest.raises(ValueError, match="bin 1"):
            _binned(bin_workspace_gb=[10.0, 3.0])   # bin 1 downloads 4

    def test_centroid_fallback_is_checked_against_every_bin(self):
        with pytest.raises(ValueError, match="bin 1"):
            _binned(workspace_gb=3.5)

    def test_sampled_pareto_jobs_never_fall_below_larger_transfer(self):
        with pytest.warns(UserWarning):
            centroid = _centroid(upload_gb=2.0, workspace_gb=2.0)
        for e in _events(centroid).events:
            larger_s = max(e.download_duration_s, e.upload_duration_s)
            assert e.workspace_gb >= larger_s * 0.5 - 1e-9


class TestRequiredWithStorage:
    def test_run_with_storage_names_undeclared_centroids(self, batch_cfg, registry, tmp_path):
        cfg = batch_cfg.model_copy(update={"storage": StoragePoolConfig()})
        with pytest.raises(ValueError, match="BSIM-145.*c1"):
            run_one(_events(_centroid()), cfg, registry, tmp_path / "events.json")

    def test_run_without_storage_needs_no_declaration(self, batch_cfg, registry, tmp_path):
        assert batch_cfg.storage is None
        run_one(_events(_centroid()), batch_cfg, registry, tmp_path / "events.json")
