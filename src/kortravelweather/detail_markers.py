"""지도 마커가 상세 상태(Valkey 세대)에서 현재값과 가까운 예보를 고르는 규칙.

관리 지도(``/v1/weather/markers?view=compact``)는 DB에서 위치마다 수십 행을 찾고 원문까지 읽었다.
같은 승인 자료로 만든 상세 상태가 이미 있으므로(ADR-107) 먼저 그것을 읽는다. 행을 고르는 규칙은
``WeatherRepository.marker_values_many``에 종류를 준 경우와 같다.

- 현재값: 위치·지표마다 관측 시각이 가장 늦은 한 행.
- 예보: 지금 시간(정각) 이후에서 위치·지표마다 가장 이른 한 행.

다음은 DB에서 다시 읽는다(:attr:`MarkerSummary.current_missing`·``forecast_missing``).

- 세대가 없거나 읽을 수 없거나, writer가 상한보다 오래 확인하지 않은 묶음: 모든 위치
- 고른 값이 하나도 없는 위치(저장 값이 깨졌거나 남은 예보가 없는 때도 같다)
- 고른 관측 가운데 하나라도 시각이 상한보다 오래된 위치

이 모듈은 I/O를 하지 않는다.
"""

from __future__ import annotations

import json
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Final

from .detail_state import DATASET_CURRENT, DATASET_FORECASTS, DetailDataset
from .detail_store import DatasetRead

MARKER_METRICS: Final = frozenset({"TEMP", "T1H", "TMP", "WEATHER_CODE", "SKY", "PTY"})
"""``repository._MARKER_METRIC_KEYS``와 같은 목록(시험이 대조한다)."""
CURRENT_KINDS: Final = frozenset({"observed", "nowcast"})
FORECAST_KINDS: Final = ("ultra_short", "short", "mid")


@dataclass(frozen=True, slots=True)
class MarkerPick:
    provider: str
    metric_key: str
    value: float | str
    target_at: datetime


@dataclass(slots=True)
class MarkerSummary:
    current: dict[str, list[MarkerPick]] = field(default_factory=dict)
    forecast: dict[str, list[MarkerPick]] = field(default_factory=dict)
    #: 이 묶음을 DB에서 읽어야 하는 위치(요청 순서).
    current_missing: list[str] = field(default_factory=list)
    forecast_missing: list[str] = field(default_factory=list)


def marker_datasets(kinds: Collection[str]) -> list[DetailDataset]:
    """요청한 종류에 필요한 데이터셋. 외부 예보는 원래 종류를 적지 않아 따로 확인한다."""
    datasets = [DATASET_CURRENT] if CURRENT_KINDS.intersection(kinds) else []
    styles = [style for style in FORECAST_KINDS if style in kinds]
    if styles:
        datasets.extend(DATASET_FORECASTS[style] for style in (*styles, "external"))
    return datasets


def _usable(dataset: DetailDataset, read: DatasetRead, now: datetime) -> bool:
    return (
        read.status == "ok" and read.meta is not None
        and now - read.meta.checked_at <= dataset.max_lag
    )


def _newer(rank: tuple[Any, ...], best: tuple[tuple[Any, ...], MarkerPick] | None) -> bool:
    return best is None or rank > best[0]


def _pick_current(
    raw: bytes, *, kinds: Collection[str], providers: Collection[str] | None,
) -> list[MarkerPick]:
    best: dict[str, tuple[tuple[Any, ...], MarkerPick]] = {}
    for row in json.loads(raw)["observations"]:
        metric = row["metric_key"]
        if (metric not in MARKER_METRICS or row["value"] is None
                or row["forecast_style"] not in kinds
                or providers is not None and row["provider"] not in providers):
            continue
        target = datetime.fromisoformat(row["target_at"])
        rank = (target, datetime.fromisoformat(row["known_at"]), row["provider"])
        if _newer(rank, best.get(metric)):
            best[metric] = rank, MarkerPick(row["provider"], metric, row["value"], target)
    return [best[metric][1] for metric in sorted(best)]


def _pick_forecast(
    raws: Sequence[bytes], *, providers: Collection[str] | None, since: datetime,
) -> list[MarkerPick]:
    best: dict[str, tuple[tuple[Any, ...], MarkerPick]] = {}
    for raw in raws:
        for group in json.loads(raw)["groups"]:
            if providers is not None and group["provider"] not in providers:
                continue
            series = {k: v for k, v in group["metrics"].items() if k in MARKER_METRICS}
            if not series:
                continue
            targets = [datetime.fromisoformat(value) for value in group["target_at"]]
            known = datetime.fromisoformat(group["known_at"])
            for metric, values in series.items():
                found = min((
                    (target, value) for target, value in zip(targets, values, strict=True)
                    if target >= since and value is not None
                ), key=lambda pair: pair[0], default=None)
                if found is None:
                    continue
                # 이른 시각이 먼저이고, 같은 시각이면 늦게 받은 값이다.
                rank = (since - found[0], known, group["provider"])
                if _newer(rank, best.get(metric)):
                    best[metric] = rank, MarkerPick(group["provider"], metric, found[1], found[0])
    return [best[metric][1] for metric in sorted(best)]


def summarize_markers(
    ids: Sequence[str], reads: Mapping[str, DatasetRead], *, kinds: Collection[str],
    providers: Collection[str] | None, now: datetime,
) -> MarkerSummary:
    """:func:`marker_datasets`의 읽기(``ids`` 순서) → 고른 행과 DB에서 읽을 위치."""
    summary = MarkerSummary()
    since = now.replace(minute=0, second=0, microsecond=0)
    wants_current = bool(CURRENT_KINDS.intersection(kinds))
    styles = [style for style in FORECAST_KINDS if style in kinds]

    current = reads.get(DATASET_CURRENT.name)
    current_ok = wants_current and current is not None and _usable(DATASET_CURRENT, current, now)
    names = [DATASET_FORECASTS[style].name for style in (*styles, "external")] if styles else []
    forecast_ok = bool(names) and all(
        dataset.name in reads and _usable(dataset, reads[dataset.name], now)
        for dataset in DATASET_FORECASTS.values() if dataset.name in names
    )
    if forecast_ok and len(styles) < len(FORECAST_KINDS):
        # 외부 예보 묶음에는 원래 종류가 없다. 일부 종류만 고른 요청에는 섞을 수 없다.
        meta = reads[DATASET_FORECASTS["external"].name].meta
        forecast_ok = meta is not None and meta.count == 0

    limit = DATASET_CURRENT.max_age
    if current_ok and current is not None and current.meta is not None:
        limit = timedelta(seconds=current.meta.max_age_seconds or limit.total_seconds())
    for index, location_id in enumerate(ids):
        if wants_current:
            picked = _safely(
                _pick_current, current.values[index] if current_ok and current else None,
                kinds=kinds, providers=providers,
            )
            if not picked or any(now - pick.target_at > limit for pick in picked):
                summary.current_missing.append(location_id)
            else:
                summary.current[location_id] = picked
        if styles:
            picked = _safely(_pick_forecast, [
                raw for name in names if (raw := reads[name].values[index]) is not None
            ] if forecast_ok else None, providers=providers, since=since)
            if not picked:
                summary.forecast_missing.append(location_id)
            else:
                summary.forecast[location_id] = picked
    return summary


def _safely(pick: Any, raw: Any, **options: Any) -> list[MarkerPick]:
    """저장 값이 없거나 모양과 다르면 빈 목록이다(DB에서 읽는다)."""
    if not raw:
        return []
    try:
        return pick(raw, **options)
    except (ValueError, KeyError, TypeError, AttributeError):
        return []
