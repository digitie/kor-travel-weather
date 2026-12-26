"""지점마다 원천을 마지막으로 받은 시각과 그 원천의 신선도 상한.

``source_status``는 묶음 전체의 상태라 한 지점만 늦어도 ``stale``이다. 여기서는 승인 inventory나
고정 snapshot의 위치별 시각을 그대로 읽어, 지점이 쓰는 측정소와 격자를 따로 판단하게 한다.
값이나 artifact는 읽지 않는다.
"""

from __future__ import annotations

from collections.abc import Collection
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

from sqlalchemy import select, tuple_

from .export_artifacts import ExportArtifactError
from .export_capacity import any_of, batched_rows
from .export_daily_store import daily_coverage_table
from .export_external_cohorts import external_cohort_table
from .export_heads import export_head_tables
from .export_inventory import MAX_INVENTORY_ROWS, export_inventory_table
from .export_inventory_selection import (
    ROTATING_DATASETS,
    SDK_NETWORKS,
    CohortRotation,
    scope_max_age,
    source_expiry,
    source_max_age,
)
from .export_snapshots import export_snapshot_tables

#: 지점별 승인을 남기지 않는 수집. 특보는 구역으로, 측정소 목록은 한 묶음으로 받는다.
UNLOCATED_DATASETS = frozenset({
    "kma_weather_alerts", "kma_regional_alert_events", "airkorea_station_catalog",
})


@dataclass(frozen=True, slots=True)
class LocationTime:
    """한 위치가 쓰는 원천 하나의 시각과 신선도 상한."""

    #: 마지막으로 성공해 받은 시각.
    collected_at: datetime
    #: 받은 값의 기준 시각(관측·발표). 원천이 옛 값을 계속 주면 이 시각만 늙는다.
    revised_at: datetime
    max_age: timedelta

    def delayed(self, now: datetime) -> bool:
        return now - min(self.collected_at, self.revised_at) > self.max_age

    def earliest(self, other: LocationTime | None) -> LocationTime:
        """한 위치를 여러 조각으로 받는 원천(중기예보)은 가장 이른 조각을 따른다."""
        return self if other is None else LocationTime(
            min(self.collected_at, other.collected_at), min(self.revised_at, other.revised_at),
            min(self.max_age, other.max_age),
        )


@dataclass(frozen=True, slots=True)
class LocationCounts:
    total: int = 0
    #: 상한을 넘었지만 아직 값을 내는 지점.
    delayed: int = 0
    #: 만료해 값을 내지 않지만 수집은 계속 요청하는 지점.
    lost: int = 0


@dataclass(frozen=True, slots=True)
class SourceTimes:
    """원천 하나의 위치별 시각."""

    locations: dict[str, LocationTime] = field(default_factory=dict)
    #: 만료했고 원천이 더는 주지 않는 위치. 끊김으로 세지 않는다.
    gone: frozenset[str] = frozenset()

    def count(self, dataset: str, now: datetime) -> LocationCounts:
        kept = [at for key, at in self.locations.items() if key not in self.gone]
        lost = sum(now - at.collected_at > source_expiry(dataset) for at in kept)
        return LocationCounts(len(kept), sum(at.delayed(now) for at in kept) - lost, lost)


def _gone(dataset, locations, targets, rotation, now):
    """만료한 위치 가운데 원천이 더는 주지 않는 것.

    한 응답에 관측망 전체를 주는 원천(``SDK_NETWORKS``)은 다른 지점을 만료 기간보다 나중에 주었는데
    이 지점만 없으면 뺀다. 원천이 통째로 끊기면 모두 함께 늙으므로 끊김으로 남는다. 지점마다
    요청하는 원천은 최근 회차가 요청하지 않은 지점을 뺀다. 나눠 도는 격자는 차례를 기다리는 것이라
    빼지 않는다.
    """
    expiry = source_expiry(dataset)
    expired = {key for key, at in locations.items() if now - at.collected_at > expiry}
    if not expired:
        return frozenset()
    if dataset in SDK_NETWORKS:
        newest = max(at.collected_at for at in locations.values())
        return frozenset(
            key for key in expired if newest - locations[key].collected_at > expiry
        )
    if targets is None or (rotation is not None and rotation.runs > 1):
        return frozenset()
    return frozenset(expired - {target["location_id"] for target in targets})


def read_location_times(
    connection, metadata, expected: Collection[tuple[str, str]], *,
    now: datetime | None = None, daily: bool = False,
) -> dict[tuple[str, str], SourceTimes]:
    """``(provider, dataset_key)``별 :class:`SourceTimes`. 승인이 하나도 없는 원천은 넣지 않는다.

    ``daily``이면 승인이 아니라 일별 요약을 계산한 원천의 시각을 쓴다. 요약이 멈추면 승인은 새로워도
    값은 옛것이다. 아직 요약이 없는 위치는 넣지 않는다. 꺼진 위치는 뺀다.
    """
    if not expected:
        return {}
    now = now or datetime.now(UTC)
    table = export_inventory_table(metadata)
    catalog = metadata.tables["weather_locations"]
    _heads, generations, *_ = export_head_tables(metadata)
    source, rows_from = table, table.join(catalog, catalog.c.location_id == table.c.location_id)
    if daily:
        # 요약 진도에는 dataset_key가 없다. 같은 위치의 같은 namespace 승인으로 잇는다.
        source = daily_coverage_table(metadata)
        rows_from = rows_from.join(
            source, (source.c.location_id == table.c.location_id)
            & (source.c.namespace == table.c.namespace),
        )
    rows = connection.execute(select(
        table.c.provider, table.c.dataset_key, table.c.location_id,
        source.c.source_collected_at, source.c.generation_id,
    ).select_from(rows_from).where(
        tuple_(table.c.provider, table.c.dataset_key).in_(sorted(expected)),
        catalog.c.enabled.is_(True),
    ).limit(MAX_INVENTORY_ROWS + 1)).all()
    if len(rows) > MAX_INVENTORY_ROWS:
        raise ExportArtifactError("승인 위치 상한을 넘었습니다.")
    # 위치마다 세대를 JOIN하지 않는다. 서로 다른 세대만 기본키로 읽는다.
    revised = {row.generation_id: row.data_revision_at for row in batched_rows(
        connection, lambda keys: select(
            generations.c.generation_id, generations.c.data_revision_at,
        ).where(any_of(generations.c.generation_id, keys)),
        sorted({row.generation_id for row in rows}),
    )}
    late = {
        (row.provider, row.dataset_key) for row in rows
        if row.dataset_key in ROTATING_DATASETS
        or now - row.source_collected_at > source_expiry(row.dataset_key)
    }
    cohorts = external_cohort_table(metadata)
    targets = {
        (row.provider, row.dataset_key): row.targets for row in connection.execute(select(
            cohorts.c.provider, cohorts.c.dataset_key, cohorts.c.targets,
        ).where(tuple_(cohorts.c.provider, cohorts.c.dataset_key).in_(sorted(late))))
    } if late else {}
    rotations = {
        key: CohortRotation.of(declared)
        for key, declared in targets.items() if key[1] in ROTATING_DATASETS
    }
    found: dict[tuple[str, str], dict[str, LocationTime]] = {}
    for row in rows:
        key = (row.provider, row.dataset_key)
        rotation = rotations.get(key)
        limit = rotation and rotation.max_age(row.dataset_key, row.location_id)
        times = found.setdefault(key, {})
        times[row.location_id] = LocationTime(
            row.source_collected_at,
            # 요약을 만든 세대가 이미 정리됐으면 받은 시각만으로 판단한다.
            revised.get(row.generation_id, row.source_collected_at),
            limit or source_max_age(row.dataset_key),
        ).earliest(times.get(row.location_id))
    return {
        key: SourceTimes(times, _gone(key[1], times, targets.get(key), rotations.get(key), now))
        for key, times in found.items()
    }


def read_snapshot_times(
    connection, metadata, snapshot_ids: Collection[str],
) -> dict[tuple[str, str], SourceTimes]:
    """고정 snapshot이 실제로 담은 값의 원천별 시각.

    승인표가 아니라 snapshot에서 읽는다. 앞선 snapshot으로 물러났을 때 새 승인 시각을 옛 값에
    붙이지 않는다.
    """
    if not snapshot_ids:
        return {}
    snapshots = export_snapshot_tables(metadata)[0]
    found: dict[tuple[str, str], SourceTimes] = {}
    for manifest in connection.scalars(select(snapshots.c.manifest).where(
        snapshots.c.snapshot_id.in_(list(snapshot_ids)),
    )):
        for scope in manifest.get("scopes", []):
            if not scope.get("source_collected_at"):
                continue
            at = LocationTime(
                datetime.fromisoformat(scope["source_collected_at"]),
                datetime.fromisoformat(scope["data_revision_at"]), scope_max_age(scope),
            )
            times = found.setdefault(
                (scope["provider"], scope["dataset_key"]), SourceTimes(),
            ).locations
            for location_id in scope["location_ids"]:
                times[location_id] = at.earliest(times.get(location_id))
    return found


def bundle_max_age(
    times: Collection[SourceTimes], oldest: datetime | None,
) -> timedelta | None:
    """원천이 섞인 묶음에서 ``oldest``의 나이가 이 값을 넘으면 어느 원천이든 하나는 상한을 넘었다.

    묶음의 시각은 가장 이른 것 하나뿐이라 상한 하나로는 원천마다의 상한을 나타낼 수 없다. 그래서
    가장 먼저 상한에 닿는 시각을 ``oldest``부터의 나이로 바꾼다. 신선도 창 밖은 묶음의 시각에도
    들지 않으므로 뺀다.
    """
    if oldest is None:
        return None
    deadline = min((
        at.collected_at + at.max_age for source in times for at in source.locations.values()
        if at.collected_at >= oldest
    ), default=None)
    return None if deadline is None else max(deadline - oldest, timedelta(0))


__all__ = [
    "UNLOCATED_DATASETS", "LocationCounts", "LocationTime", "SourceTimes", "bundle_max_age",
    "read_location_times", "read_snapshot_times",
]
