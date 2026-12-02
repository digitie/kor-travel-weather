"""서비스 export reader 한 곳 생성 — API route와 상세 상태 writer가 같은 reader를 쓴다.

``/v1/service/exports/*``(Map W1~W5)와 Dagster 상세 상태 writer(ADR-107)가 같은 승인 집합을
읽도록 reader 종류·인자 규칙을 여기 한 곳에 둔다. 요청별 캐시·조건부 응답·취소는 호출자 몫이다.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from .export_daily_reader import DailySummaryExports
from .export_forecasts import FrozenForecastExports
from .export_locations import FrozenLocationExports
from .export_snapshots import FrozenCurrentExports
from .export_source_registry import ExportSourceSelection

#: 앱 공용 승인 선택(selection cache)을 쓰는 resource.
SHARED_SELECTION_RESOURCES = frozenset({"current", "daily-summaries", "forecasts"})


def build_export_reader(
    repository: Any,
    artifacts: Any,
    resource: str,
    *,
    signing_key: str,
    snapshot_cache: Any,
    selection_cache: Any,
    selection: ExportSourceSelection | None = None,
    style: str | None = None,
    since: datetime | None = None,
    days: int = 14,
    location_id: str | None = None,
) -> Any:
    """``resource``(locations·current·forecasts·daily-summaries)의 frozen reader."""
    reader_class: Any = {
        "forecasts": FrozenForecastExports,
        "daily-summaries": DailySummaryExports,
        "locations": FrozenLocationExports,
    }.get(resource, FrozenCurrentExports)
    if resource == "forecasts" and style == "mid":
        from .export_mid_reader import FrozenMidForecastExports

        reader_class = FrozenMidForecastExports
    shares_selection = resource in SHARED_SELECTION_RESOURCES
    return reader_class(
        repository,
        artifacts,
        snapshot_cache=snapshot_cache,
        signing_key=signing_key,
        immutable_reads=resource == "current",
        # 삭제 epoch token: head·plan 삭제 뒤 공용 선택을 다시 읽는다.
        page_liveness=shares_selection,
        **({"selection_cache": selection_cache} if shares_selection else {}),
        **(
            {"providers": selection.providers, "source_inventory": True,
             "expected_sources": selection.expected, "optional_sources": selection.optional}
            if selection is not None else {}
        ),
        **({"style": style, "since": since} if resource == "forecasts" else {}),
        **({"days": days, "location_id": location_id} if resource == "daily-summaries" else {}),
    )
