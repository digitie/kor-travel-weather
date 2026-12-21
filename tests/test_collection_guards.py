"""외부 요청이나 실제 DB 없이 수집기의 중단·교체 경계를 확인한다."""

from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock

import pytest
from kortravelcommon import page_progress

from kortravelweather import export_heads
from kortravelweather.export_artifacts import ExportArtifactError
from kortravelweather.export_heads import ExportHeads, ScopeDescriptor
from kortravelweather.export_locations import FrozenLocationExports
from kortravelweather.providers.airkorea import fetch_sido_measurements


@pytest.fixture(autouse=True)
def clean_postgresql_database():
    """모든 트랜잭션이 모의 객체이므로 공용 DB 초기화가 필요 없다."""


@pytest.mark.parametrize("replay", [False, True])
@pytest.mark.parametrize("previous", [None, 0, 3, 4, 5])
def test_point_count_checked_before_immutable_plan(monkeypatch, replay, previous):
    desc = ScopeDescriptor(
        entity_type="grid",
        entity_id="60:127",
        nx=60,
        ny=127,
        location_ids=("a", "b"),
        normalizer_revision="v1",
        winner_policy_revision="v1",
    )
    now = datetime(2026, 10, 21, 4, tzinfo=UTC)
    row = dict(baseDate="20261021", baseTime="1200", nx=60, ny=127, category="T1H", obsrValue="1")
    record = dict(
        provider=desc.provider,
        dataset_key=desc.dataset_key,
        source_entity_type=desc.entity_type,
        source_entity_id=desc.entity_id,
        fetched_at=now,
        source_record_key="test",
        payload={
            "rows": [row],
            "response_metadata": {
                "base_date": row["baseDate"],
                "base_time": row["baseTime"],
                "request_params": {"nx": 60, "ny": 127},
                "pagination": {
                    "expected_total_count": 1,
                    "received_item_count": 1,
                    "page_count": 1,
                    "complete": True,
                },
            },
        },
    )
    plan = dict(
        descriptor=desc.model_dump(mode="json"),
        namespace=desc.namespace,
        bound_at=now,
        source_input_digest="other",
    )
    heads = ExportHeads(None)
    session = Mock()
    session.execute.return_value.mappings.return_value.one.return_value = plan
    session.scalar.return_value = previous
    monkeypatch.setattr(heads, "_transaction", lambda: nullcontext(session))
    monkeypatch.setattr(
        heads.lifecycle, "_locked", lambda *_: ({"status": "running"}, {"status": "preparing"})
    )
    monkeypatch.setattr(export_heads, "_current_owners", lambda *_: None)
    identity = SimpleNamespace(attempt_id="attempt")
    with pytest.raises(ExportArtifactError) as exc:
        if replay:
            heads._bind_replayed_response(
                identity,
                record,
                desc,
                values=export_heads._normalize(desc, record, desc.location_ids),
                revision=now,
                policy="latest-retrieval-v1",
            )
        else:
            heads.bind_kma_response(identity, record)
    if previous == 5:
        assert str(exc.value) == (
            "직전 성공 대비 비정상 축소 원천은 재확인이 필요합니다."
            if replay
            else "이전 성공 대비 절반 미만으로 축소된 원천은 재확인이 필요합니다."
        )
    else:
        assert str(exc.value) == "완결 응답 계획은 변경할 수 없습니다."
    (query,) = session.scalar.call_args.args
    assert desc.namespace in query.compile().params.values()
    assert session.execute.call_count == 1


@pytest.mark.parametrize(
    "count, disabled, reuse",
    [
        (0, [], True),
        (2, [], False),
        (3, [], True),
        (3, ["1"], True),
        (3, ["1", "2"], False),
    ],
)
def test_location_decline_respects_explicit_disables(monkeypatch, count, disabled, reuse):
    repo = MagicMock()
    reader = FrozenLocationExports(repo, None, signing_key="test")
    conn = repo.engine.connect.return_value.execution_options.return_value.__enter__.return_value
    previous = {
        "manifest": {"locations": [{"location_id": str(i)} for i in range(count)]},
        "issue_order": 1,
        "expires_at": datetime.now(UTC) + timedelta(hours=1),
    }
    monkeypatch.setattr(reader, "_previous", lambda _: previous)
    row = dict(
        location_id="0", name="서울", latitude=37, longitude=127, updated_at=datetime.now(UTC)
    )
    result = Mock()
    result.mappings.return_value = [row] if count else []
    addresses = Mock()
    addresses.mappings.return_value = []
    existing = Mock()
    existing.mappings.return_value.one_or_none.return_value = None
    conn.execute.side_effect = [None, result, addresses, existing, None]
    conn.scalars.return_value = disabled
    frozen = reader._freeze_locations()
    assert frozen.get("_reused", False) is reuse
    assert conn.scalars.call_count == int(count == 3)


@pytest.mark.parametrize(
    "pages, expected",
    [
        ([["A", "B"], [" A", "B "]], ["A", "B"]),
        ([["A", "B"], ["B", "C"], ["A", "C"]], ["A", "B", "C"]),
        ([["A", "A"], ["B"]], ["A", "A", "B"]),
        ([["A", "B"], ["B", "C"], ["C", "D"], ["D", "E"]], ["A", "B", "C", "D", "E"]),
        ([["A", "B"], ["C", "D"], ["E", "F"]], ["A", "B", "C", "D", "E"]),
    ],
)
async def test_airkorea_progress_keeps_global_seen_names_and_page_budget(
    monkeypatch, pages, expected
):
    calls = []

    async def fetch(sido, *, page_no, num_of_rows):
        calls.append(page_no)
        return [SimpleNamespace(station_name=n) for n in pages[page_no - 1]]

    check = Mock(wraps=page_progress.check_page_progress)
    monkeypatch.setattr(page_progress, "check_page_progress", check)
    rows = await fetch_sido_measurements(
        SimpleNamespace(sido_measurements=fetch),
        sido_name="서울",
        max_stations=5,
        page_size=2,
    )
    assert [r.station_name for r in rows] == expected
    assert calls == list(range(1, len(pages) + 1))
    assert [c.kwargs["page_number"] for c in check.call_args_list] == calls
    assert all(c.kwargs["max_pages"] == 4 for c in check.call_args_list)
    assert check.call_args_list[0].args[0] is None
    for first, second in zip(check.call_args_list, check.call_args_list[1:], strict=False):
        assert first.args[1] == second.args[0]


async def test_airkorea_last_full_page_is_kept_without_requesting_another():
    async def fetch(sido, *, page_no, num_of_rows):
        assert page_no <= 4
        return [SimpleNamespace(station_name=n) for n in ("A", "B", str(page_no))]

    rows = await fetch_sido_measurements(
        SimpleNamespace(sido_measurements=fetch), sido_name="서울", max_stations=7, page_size=3
    )
    assert [row.station_name for row in rows] == ["A", "B", "1", "2", "3", "4"]


@pytest.mark.parametrize("budget, size", [(0, 1), (1, 0), (-1, 2)])
async def test_airkorea_invalid_budget_precedes_missing_method(budget, size):
    with pytest.raises(ValueError) as exc:
        await fetch_sido_measurements(
            object(), sido_name="서울", max_stations=budget, page_size=size
        )
    assert str(exc.value) == "AirKorea measurement budget은 양수여야 합니다."
