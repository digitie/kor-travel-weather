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


def test_a_page_issued_on_retry_drops_the_first_attempts_reuse_proof(
    approved_catalog, tmp_path, monkeypatch,
):
    """첫 발급 시도 중 head가 바뀌고 보존 정리가 이전 세대 plan을 지우면, 재시도로 만든 페이지는
    이전 세대를 재사용 증거로 남기지 않는다(남기면 60초 동안 거짓 무결성 오류)."""
    from test_export_heads import _candidate

    from kortravelweather.export_daily import KST
    from kortravelweather.export_heads import ScopeDescriptor

    repo, store, keys = approved_catalog
    with repo.engine.connect() as connection:
        old = connection.scalar(text("SELECT generation_id FROM weather_export_heads"))
    original, calls = FrozenCurrentExports._issue_frozen, []

    def promote_and_prune():
        revision = (datetime.now(KST) - timedelta(days=1)).replace(
            hour=9, minute=0, second=0, microsecond=0,
        )
        descriptor = ScopeDescriptor(
            entity_type="weather_response", entity_id="grid:60:127", nx=60, ny=127,
            location_ids=tuple(sorted(keys)), normalizer_revision="kma-v1",
            winner_policy_revision="kma-base-v1",
        )
        heads, identity, capture, *_ = _candidate(
            repo, tmp_path / "retry", descriptor, revision=revision, value="13.5", cohort=True,
            artifacts=store,
        )
        assert heads.promote(identity, capture.artifacts) == "PUBLISHED"
        with repo.engine.begin() as connection:  # artifact GC가 이전 세대 파일을 지웠다
            connection.execute(text(
                "DELETE FROM weather_export_artifacts WHERE digest IN (SELECT c.artifact_digest "
                "FROM weather_export_chunks c JOIN weather_export_generations g "
                "ON g.attempt_id = c.attempt_id WHERE g.generation_id = :old)"
            ), {"old": old})
        prune_export_attempts(repo, now=datetime.now(UTC) + timedelta(days=8))
        with repo.engine.connect() as connection:
            assert connection.scalar(text(
                "SELECT count(*) FROM weather_export_scope_plans p "
                "JOIN weather_export_generations g "
                "ON g.attempt_id = p.attempt_id WHERE g.generation_id = :old"
            ), {"old": old}) == 0  # 정리가 이전 세대의 plan을 정말 지웠다

    def issue(self, plan):
        calls.append(1)
        if len(calls) == 1:
            promote_and_prune()
        return original(self, plan)

    monkeypatch.setattr(FrozenCurrentExports, "_issue_frozen", issue)
    reader = _reader(repo, store)
    reader.page("current", limit=5, cursor=None)
    assert len(calls) == 2  # 첫 발급이 plan 유실로 되돌아가 새 head로 다시 발급했다
    assert old not in reader.reuse_generations
    reader.validate_reusable_page()  # 거짓 무결성 오류가 없다
