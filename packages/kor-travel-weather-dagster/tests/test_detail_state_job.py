"""ADR-107 상세 상태 writer job — 실행 조건과 결과 판정."""

from __future__ import annotations

import logging
from types import SimpleNamespace

import pytest
from dagster import Failure
from kortravelweather_dagster import detail_state

from kortravelweather.settings import WeatherSettings


def test_writer_runs_only_with_valkey_and_service_exports(tmp_path):
    assert not detail_state.detail_state_enabled(WeatherSettings(environment="development"))
    assert not detail_state.detail_state_enabled(WeatherSettings(
        environment="development", valkey_url="redis://127.0.0.1:12204/0",
    ))
    assert detail_state.detail_state_enabled(WeatherSettings(
        environment="development", valkey_url="redis://127.0.0.1:12204/0",
        service_exports_enabled=True, service_export_artifact_root=tmp_path,
    ))


class _Context:
    def __init__(self):
        self.log = logging.getLogger("detail-state-test")
        self.metadata = None
        self.resources = SimpleNamespace(weather_repository=SimpleNamespace(
            create_repository=lambda: SimpleNamespace(engine=SimpleNamespace(dispose=lambda: None)),
        ))

    def add_output_metadata(self, metadata):
        self.metadata = metadata


def _patch(monkeypatch, outcomes):
    monkeypatch.setattr(detail_state, "detail_state_enabled", lambda settings: True)
    from kortravelweather import detail_store

    monkeypatch.setattr(detail_store, "make_client", lambda settings, timeout=None: SimpleNamespace(
        register_script=lambda script: None, close=lambda: None,
    ))
    monkeypatch.setattr(detail_state, "refresh_detail_state", lambda *args, **kwargs: [
        {"dataset": d.name, "outcome": outcome}
        for d, outcome in zip(detail_state.CURRENT_GROUP, outcomes, strict=True)
    ])


def test_not_ready_and_unchanged_are_success_and_failures_fail_the_run(monkeypatch):
    _patch(monkeypatch, ["swapped", "unchanged", "not_ready"])
    context = _Context()
    reports = detail_state.run_detail_state(context, detail_state.CURRENT_GROUP)
    assert [r["outcome"] for r in reports] == ["swapped", "unchanged", "not_ready"]
    assert context.metadata["current.outcome"] == "unchanged"
    _patch(monkeypatch, ["swapped", "failed", "refused"])
    with pytest.raises(Failure, match="current, daily_summaries"):
        detail_state.run_detail_state(_Context(), detail_state.CURRENT_GROUP)


def test_disabled_writer_reports_without_touching_valkey(monkeypatch):
    monkeypatch.setattr(detail_state, "detail_state_enabled", lambda settings: False)
    reports = detail_state.run_detail_state(_Context(), detail_state.FORECAST_GROUP)
    assert {r["outcome"] for r in reports} == {"disabled"}
