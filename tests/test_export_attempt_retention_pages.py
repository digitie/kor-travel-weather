"""끝난 attempt 보존 정리가 plan을 지워도(페이지 생존 epoch 증가) 재사용 페이지는 살아남는다.

재사용 페이지는 epoch가 바뀌면 자기가 쓴 generation·plan만 직접 다시 확인한다. 실제로 쓴 plan이
사라졌을 때만 무결성 오류다.
"""

from __future__ import annotations

import time
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import text
from test_export_attempt_retention import _attempt, _run
from test_export_daily import daily_repository as daily_repository  # noqa: F401
from test_export_first_page_queries import approved_catalog as approved_catalog  # noqa: F401

from kortravelweather.export_artifacts import ExportArtifactError
from kortravelweather.export_attempt_retention import prune_export_attempts
from kortravelweather.export_page_cache import ExportPageCache
from kortravelweather.export_selection_cache import ExportSelectionCache
from kortravelweather.export_snapshots import FrozenCurrentExports


def _reader(repo, store):
    return FrozenCurrentExports(
        repo, store, signing_key="retention-pages", source_inventory=True,
        expected_sources=(("python-kma-api", "kma_ultra_short_nowcast"),),
        selection_cache=ExportSelectionCache(), page_liveness=True,
    )


def _prune_an_unrelated_attempt(repo) -> None:
    old = datetime.now(UTC) - timedelta(days=10)
    with repo.engine.begin() as connection:
        run = _run(connection, old)
        _attempt(connection, run, at=old, status="failed", published=False)
    assert prune_export_attempts(repo)["deleted"] == 1


def test_a_cached_page_survives_a_prune_of_unrelated_attempts(approved_catalog):
    repo, store, _keys = approved_catalog
    cache, calls = ExportPageCache(clock=time.monotonic), []

    def load_for(reader):
        def load():
            calls.append(1)
            return reader.page("current", limit=5, cursor=None)
        return load

    first = _reader(repo, store)
    page = cache.read("k", first, load_for(first))
    _prune_an_unrelated_attempt(repo)
    again = _reader(repo, store)
    assert cache.read("k", again, load_for(again)) == page
    assert len(calls) == 1  # 다시 만들지 않고 재사용했다.


def test_losing_a_plan_the_page_used_is_still_an_integrity_error(approved_catalog):
    repo, store, _keys = approved_catalog
    reader = _reader(repo, store)
    reader.page("current", limit=5, cursor=None)
    reader.validate_reusable_page()
    with repo.engine.begin() as connection:
        connection.execute(text(
            "DELETE FROM weather_export_scope_plans WHERE attempt_id IN ("
            "SELECT attempt_id FROM weather_export_generations)"
        ))
    with pytest.raises(ExportArtifactError):
        reader.validate_reusable_page()
