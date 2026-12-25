"""지점마다 원천을 마지막으로 받은 시각과 그 원천의 신선도 상한.

``source_status``는 묶음 전체의 상태라 한 지점만 늦어도 ``stale``이다. 여기서는 승인 inventory나
고정 snapshot의 위치별 수집 시각을 그대로 읽어, 지점이 쓰는 측정소와 격자를 따로 판단하게 한다.
값이나 artifact는 읽지 않는다.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Collection
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

from sqlalchemy import func, select, tuple_

from .export_artifacts import ExportArtifactError
from .export_external_cohorts import external_cohort_table
from .export_inventory import MAX_INVENTORY_ROWS, export_inventory_table
from .export_inventory_selection import (
    ROTATING_DATASETS,
    manifest_max_age,
    rotation_max_ages,
    source_expiry,
    source_max_age,
)
from .export_snapshots import export_snapshot_tables


@dataclass(frozen=True, slots=True)
class SourceTimes:
    """원천 하나의 상한과 위치별 수집 시각."""

    max_age: timedelta
    collected_at: dict[str, datetime] = field(default_factory=dict)

    def delayed(self, now: datetime) -> int:
        return sum(now - at > self.max_age for at in self.collected_at.values())


def read_location_times(
    connection, metadata, expected: Collection[tuple[str, str]], *, now: datetime | None = None,
) -> dict[tuple[str, str], SourceTimes]:
    """``(provider, dataset_key)``별 :class:`SourceTimes`. 승인이 하나도 없는 원천은 넣지 않는다.

    꺼진 위치와 만료한 승인은 export가 내지 않으므로 뺀다. 한 위치를 여러 조각으로 받는
    원천(중기예보)은 가장 이른 조각의 시각을 쓴다.
    """
    if not expected:
        return {}
    now = now or datetime.now(UTC)
    table = export_inventory_table(metadata)
    catalog = metadata.tables["weather_locations"]
    rows = connection.execute(select(
        table.c.provider, table.c.dataset_key, table.c.location_id, table.c.nx, table.c.ny,
        table.c.source_collected_at,
    ).join(catalog, catalog.c.location_id == table.c.location_id).where(
        tuple_(table.c.provider, table.c.dataset_key).in_(sorted(expected)),
        catalog.c.enabled.is_(True),
    ).limit(MAX_INVENTORY_ROWS + 1)).all()
    if len(rows) > MAX_INVENTORY_ROWS:
        raise ExportArtifactError("승인 위치 상한을 넘었습니다.")
    collected: dict[tuple[str, str], dict[str, datetime]] = defaultdict(dict)
    grids: dict[str, set] = defaultdict(set)
    for row in rows:
        if now - row.source_collected_at > source_expiry(row.dataset_key):
            continue
        if row.dataset_key in ROTATING_DATASETS:
            grids[row.dataset_key].add((row.nx, row.ny))
        times = collected[row.provider, row.dataset_key]
        previous = times.get(row.location_id)
        times[row.location_id] = (
            row.source_collected_at if previous is None else min(previous, row.source_collected_at)
        )
    cohorts = external_cohort_table(metadata)
    # KMA roster의 descriptor는 격자마다 하나다. 큰 JSON을 옮기지 않고 개수만 센다.
    limits = rotation_max_ages(grids, {
        row.dataset_key: row.taken or 0 for row in connection.execute(select(
            cohorts.c.dataset_key, func.json_array_length(cohorts.c.descriptors).label("taken"),
        ).where(
            tuple_(cohorts.c.provider, cohorts.c.dataset_key).in_(sorted(
                key for key in expected if key[1] in ROTATING_DATASETS
            )),
        ))
    }) if grids else {}
    return {
        key: SourceTimes(limits.get(key[1]) or source_max_age(key[1]), times)
        for key, times in collected.items()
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
    snapshots, _refs = export_snapshot_tables(metadata)
    found: dict[tuple[str, str], SourceTimes] = {}
    for manifest in connection.scalars(select(snapshots.c.manifest).where(
        snapshots.c.snapshot_id.in_(list(snapshot_ids)),
    )):
        for scope in manifest.get("scopes", []):
            if not scope.get("source_collected_at"):
                continue
            key = (scope["provider"], scope["dataset_key"])
            source = found.setdefault(key, SourceTimes(manifest_max_age(manifest, key[1])))
            at = datetime.fromisoformat(scope["source_collected_at"])
            for location_id in scope["location_ids"]:
                known = source.collected_at.get(location_id, at)
                source.collected_at[location_id] = min(known, at)
    return found


__all__ = ["SourceTimes", "read_location_times", "read_snapshot_times"]
