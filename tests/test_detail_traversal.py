"""상세 예보 writer는 재시도·재시작 중에도 완결된 세대 하나만 쓴다."""

from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from kortravelweather import detail_builder, export_reader_factory
from kortravelweather.detail_state import DATASET_FORECASTS
from kortravelweather.export_artifacts import ExportArtifactError, ExportGuardTimeout
from kortravelweather.export_snapshots import ExportSnapshotExpired
from kortravelweather.read_performance import record_verified_forecast_input

STAMP = "2026-12-14T11:00:00+09:00"


def _item(provider, value):
    return dict(location_id="a", provider=provider, target_at=[STAMP], metrics={"TMP": [value]},
                known_at=STAMP, published_at=STAMP)


def _page(items, snapshot="new", more=True, status="ok"):
    return {"items": items, "meta": dict(snapshot_id=snapshot, source_status=status,
                                         source_collected_at=STAMP, has_more=more,
                                         next_cursor="next" if more else None)}, ""


def test_writer_restarts_without_mixing_or_publishing_partial_pages(monkeypatch, tmp_path):
    dataset = DATASET_FORECASTS["short"]
    settings = SimpleNamespace(service_exports_enabled=True, service_export_artifact_root=tmp_path,
                               enabled_providers=["python-kma-api"])
    repository, store = Mock(), Mock()
    reader = Mock()
    monkeypatch.setattr(export_reader_factory, "build_export_reader", lambda *a, **kw: reader)
    asked = []
    monkeypatch.setattr(detail_builder, "location_sources",
                        lambda *args: asked.append(args[3]) or ({"one": b"[]"}, None))
    first, second = _item("one", 1), _item("two", None)
    pages = iter([_page([_item("one", 99)], "old"), ExportSnapshotExpired(),
                  _page([first], status="stale"), ExportGuardTimeout(),
                  _page([second, _item("one", 2)], more=False)])

    def read(**kwargs):
        record_verified_forecast_input(100)
        page = next(pages)
        if isinstance(page, Exception):
            raise page
        return page

    reader.page.side_effect = read
    logs = []
    report = detail_builder.refresh_dataset(
        repository, settings, store, dataset, sleep=lambda _: None,
        stats=detail_builder.TraversalStats(progress=logs.append),
    )
    assert [line.split()[0] for line in logs] == [
        "weather_detail_progress", "weather_detail_restart",
        "weather_detail_progress", "weather_detail_retry",
    ]
    expected, _, _ = detail_builder.build_dataset_items(dataset, [first, second])
    store.write_generation.assert_called_once()
    assert store.write_generation.call_args.args == (dataset, expected)
    assert store.write_generation.call_args.kwargs["snapshot_ids"] == ("new",)
    # 폐기한 순회가 아니라 값을 읽은 snapshot의 시각을 함께 쓴다.
    assert asked == [("new",)]
    assert store.write_generation.call_args.kwargs["sources"] == {"one": b"[]"}
    assert report["source_status"] == "stale"
    assert (report["pages"], report["rows"], report["duplicates"]) == (2, 3, 1)
    assert (report["input_bytes"], report["input_refs"]) == (500, 5)
    assert (report["retries"], report["restarts"]) == (1, 1)
    reader.page.side_effect = [_page([first]), ExportArtifactError()]
    with pytest.raises(ExportArtifactError):
        detail_builder.refresh_dataset(repository, settings, store, dataset)
    store.write_generation.assert_called_once()
