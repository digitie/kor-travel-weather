"""지점마다 원천을 마지막으로 받은 시각과 그 원천의 신선도 상한.

``source_status``는 묶음 전체의 상태라 한 지점만 늦어도 ``stale``이다. 여기서는 승인 inventory나
고정 snapshot의 위치별 시각을 그대로 읽어, 지점이 쓰는 측정소와 격자를 따로 판단하게 한다.
값이나 artifact는 읽지 않는다.
"""

from __future__ import annotations

from collections.abc import Callable, Collection, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

from sqlalchemy import case, select, text, tuple_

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
from .export_receipts import source_scope_key
from .export_snapshots import export_snapshot_tables
from .models import KST

#: 지점별 승인을 남기지 않는 수집. 특보는 구역으로, 측정소 목록은 한 묶음으로 받는다.
UNLOCATED_DATASETS = frozenset({
    "kma_weather_alerts", "kma_regional_alert_events", "airkorea_station_catalog",
    "krforest_wildfire_risk",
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
class SourceTimes:
    """원천 하나의 위치별 시각."""

    locations: dict[str, LocationTime] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class LocationGroup:
    """제때 받지 못한 지점을 까닭별로 묶은 것. 화면에서 어느 지점인지 찾는 데 쓴다."""

    #: lost, delayed, dropped(최근 회차에 없지만 아직 늦지 않음), unsupplied
    state: str
    count: int
    #: 오래된 것부터 ``MAX_GROUP_LOCATIONS``곳까지의 ``(location_id, 이름, 마지막으로 받은 시각)``.
    locations: tuple[tuple[str, str, datetime], ...]


@dataclass(frozen=True, slots=True)
class LocationCounts:
    """원천 하나가 지금 지점에 값을 대는 정도."""

    total: int = 0
    #: 상한을 넘었지만 아직 값을 내는 지점.
    delayed: int = 0
    #: 만료해 값을 내지 않지만 수집은 계속 요청하는 지점.
    lost: int = 0
    #: 받은 적은 있지만 원천이 더는 주지 않거나 결측만 주거나, 다른 지점은 오는데 오래
    #: (``UNSUPPLIED_AFTER``) 받지 못한 지점. ``total``에 넣지 않는다.
    unsupplied: int = 0
    #: 제때 받은 지점. 한 응답에 다 주는 원천은 가장 최근 회차에 들어 있던 지점이다.
    received: int = 0
    groups: tuple[LocationGroup, ...] = field(default=(), compare=False)

    @property
    def expected(self) -> int:
        """받은 적이 있는 지점 모두. 빠진 지점을 빼면 크게 줄어도 비율은 그대로로 보인다."""
        return self.total + self.unsupplied

    @property
    def shrunk(self) -> bool:
        """실행이 성공했더라도 받은 지점이 크게 줄었는가."""
        return self.expected >= SHRUNK_MIN_EXPECTED and (
            self.received < SHRUNK_RATIO * self.expected
        )


#: 받은 지점이 이 비율보다 적으면 크게 준 것으로 본다. 나눠 도는 격자가 한두 회차 밀리거나 관측소
#: 일부가 쉬는 것으로는 닿지 않는다.
SHRUNK_RATIO = 0.7
#: 지점이 이보다 적으면 한두 곳으로 비율이 크게 움직이므로 판정하지 않는다.
SHRUNK_MIN_EXPECTED = 10
#: 한 응답에 다 주는 원천(``SDK_NETWORKS``)의 한 회차가 게시를 마치는 데 걸리는 시간보다 길고
#: 보충 회차 간격(한 시간)보다 짧다. 가장 새 지점보다 이만큼 넘게 이르면 최근 회차에 없던 것이다.
NETWORK_ROUND = timedelta(minutes=30)
#: 결측만 주는지 확인할 격자나 측정소 상한. 넘는 것은 확인하지 않고 끊김으로 둔다.
MAX_MISSING_CHECKS = 50
#: 다른 지점은 오는데 만료의 이 배수보다 오래 받지 못한 지점은 원천이 주지 않는 것으로 본다. 까닭을
#: 가리지 못해도 한두 곳 때문에 끊김 경보가 끝없이 울리지 않게 한다. 화면에는 계속 남는다.
#: 최근 응답에 값이 있는 지점은 우리 쪽에서 끊긴 것이라 옮기지 않는다.
UNSUPPLIED_AFTER = 3
#: 화면에 이름을 보일 지점 상한(묶음마다).
MAX_GROUP_LOCATIONS = 10


def _gone(
    dataset: str, expired: Mapping[str, LocationTime], newest: datetime | None,
    targets: list[dict] | None, rotation: CohortRotation | None,
) -> set[str]:
    """만료한 위치 가운데 원천이 더는 주지 않거나 우리가 더는 요청하지 않는 것.

    한 응답에 관측망 전체를 주는 원천(``SDK_NETWORKS``)은 다른 지점을 만료 기간보다 나중에 주었는데
    이 지점만 없으면 뺀다. 원천이 통째로 끊기면 모두 함께 늙으므로 끊김으로 남는다. 지점마다
    요청하는 원천은 최근 회차가 요청하지 않은 지점을 뺀다. 나눠 도는 격자는 차례를 기다리는 것이라
    빼지 않는다.
    """
    if not expired:
        return set()
    if dataset in SDK_NETWORKS:
        return {
            key for key, at in expired.items()
            if newest - at.collected_at > source_expiry(dataset)
        }
    if targets is None or (rotation is not None and rotation.runs > 1):
        return set()
    return expired.keys() - {target["location_id"] for target in targets}


def count_locations(
    dataset: str, *, total: int, newest: datetime | None, late: Mapping[str, LocationTime],
    now: datetime, targets: list[dict] | None = None, rotation: CohortRotation | None = None,
    missing: Mapping[str, bool] | None = None, names: Mapping[str, str] | None = None,
) -> LocationCounts:
    """``late``는 고정 상한을 넘었거나 최근 회차에 없던 지점이다. 나머지는 제때 받은 것이다.

    ``missing``은 최근 응답이 있는 지점마다 그 응답에 새 필수 값이 없는지다. 응답을
    모르는 지점은 없다.
    """
    expiry = source_expiry(dataset)
    expired = {key: at for key, at in late.items() if now - at.collected_at > expiry}
    missing = missing or {}
    unsupplied = {key for key in expired if missing.get(key)}
    gone = _gone(dataset, expired, newest, targets, rotation)
    if dataset in SDK_NETWORKS:
        unsupplied |= gone
    else:
        # 우리가 요청을 그만둔 지점이다. 원천의 문제가 아니므로 어느 수에도 넣지 않는다.
        total -= len(gone)
        expired = {key: at for key, at in expired.items() if key not in gone}
        late = {key: at for key, at in late.items() if key not in gone}
        unsupplied -= gone
        if newest is not None and now - newest <= expiry:
            unsupplied |= {
                key for key, at in expired.items()
                if missing.get(key) is not False
                and now - at.collected_at > UNSUPPLIED_AFTER * expiry
            }
    lost = len(expired) - len(unsupplied)
    waiting = {key for key, at in late.items() if key not in expired and at.delayed(now)}
    delayed = len(waiting)
    kept = total - len(unsupplied)
    received = kept - delayed - lost
    dropped: set[str] = set()
    if dataset in SDK_NETWORKS:
        absent = {key for key, at in late.items() if newest - at.collected_at > NETWORK_ROUND}
        received = total - len(absent)
        dropped = absent - waiting - expired.keys()
    return LocationCounts(
        kept, delayed, lost, len(unsupplied), received,
        tuple(
            LocationGroup(state, len(keys), tuple(
                (key, (names or {}).get(key, key), late[key].collected_at)
                for key in sorted(keys, key=lambda key: (late[key].collected_at, key))
                [:MAX_GROUP_LOCATIONS]
            ))
            for state, keys in (
                ("lost", expired.keys() - unsupplied), ("delayed", waiting),
                ("dropped", dropped), ("unsupplied", unsupplied),
            ) if keys
        ),
    )


#: 지점 수와 늦은 지점만 가져온다. 화면과 지표가 되풀이해 읽으므로 승인표 전체를 옮기지 않는다.
_COUNTS = text("""
WITH source AS (
  SELECT * FROM unnest(
    CAST(:providers AS text[]), CAST(:datasets AS text[]),
    CAST(:limits AS float8[]), CAST(:rounds AS float8[])
  ) AS s(provider, dataset_key, max_age, round_age)
), located AS (
  SELECT a.provider, a.dataset_key, a.location_id, l.name, l.nx, l.ny,
         min(a.source_collected_at) AS collected_at,
         min(coalesce(a.data_revision_at, a.source_collected_at)) AS revised_at
  FROM weather_export_approved_locations a
  JOIN source s ON s.provider = a.provider AND s.dataset_key = a.dataset_key
  JOIN weather_locations l ON l.location_id = a.location_id AND l.enabled
  GROUP BY a.provider, a.dataset_key, a.location_id, l.name, l.nx, l.ny
), summary AS (
  SELECT provider, dataset_key, count(*) AS total, max(collected_at) AS newest
  FROM located GROUP BY provider, dataset_key
)
SELECT s.provider, s.dataset_key, m.total, m.newest,
       late.location_id, late.name, late.nx, late.ny, late.collected_at, late.revised_at
FROM summary m
JOIN source s ON s.provider = m.provider AND s.dataset_key = m.dataset_key
LEFT JOIN located late ON late.provider = m.provider AND late.dataset_key = m.dataset_key AND (
  least(late.collected_at, late.revised_at) < CAST(:now AS timestamptz) - s.max_age * interval '1 s'
  OR late.collected_at < m.newest - s.round_age * interval '1 s'
)
""")
#: 마지막 응답을 찾는 범위. 나눠 도는 격자의 한 바퀴보다 길다. 지점마다 이력을 거슬러 읽지 않게 최근
#: 응답만 시각 색인으로 한 번 훑는다. 범위 안에 응답이 없으면 결측인지 모르므로 끊김으로 둔다.
RECENT_RESPONSES = timedelta(hours=8)
_LAST_RESPONSES = text("""
WITH recent AS MATERIALIZED (
  SELECT source_record_key, provider, source_entity_type, source_entity_id, fetched_at
  FROM weather_source_records
  WHERE dataset_key = :dataset AND fetched_at >= CAST(:since AS timestamptz)
), latest AS (
  SELECT DISTINCT ON (source_entity_id) source_record_key, source_entity_id, fetched_at
  FROM recent
  WHERE provider = :provider AND source_entity_type = :type
    AND source_entity_id = ANY(CAST(:entities AS text[]))
  ORDER BY source_entity_id, fetched_at DESC
)
SELECT latest.source_entity_id, latest.fetched_at, r.payload
FROM latest JOIN weather_source_records r USING (source_record_key)
""")


#: 최근 실행을 새것부터. 같은 응답은 한 번만 저장하고 ``fetched_at``을 고치지 않으므로, 같은 응답을
#: 되풀이하는 원천에서 "마지막으로 응답을 받은 때"는 그 응답을 인용한 마지막 실행이다.
_RECENT_RUNS = text("""
SELECT run_id, started_at, finished_at FROM weather_sync_runs
WHERE provider = :provider AND dataset_key = :dataset
  AND started_at >= CAST(:since AS timestamptz)
ORDER BY started_at DESC, run_id DESC
""")
_HISTORY_BATCH = 8
_RUN_RESPONSES = text("""
SELECT run_id, source_entity_id, payload
FROM (
  SELECT s.run_id, r.source_entity_id, r.payload,
         rank() OVER (
           PARTITION BY r.source_entity_id
           ORDER BY array_position(CAST(:runs AS text[]), s.run_id::text)
         ) AS recency
  FROM weather_sync_run_sources s JOIN weather_source_records r USING (source_record_key)
  WHERE s.run_id = ANY(CAST(:runs AS text[])) AND r.source_entity_type = :type
    AND r.source_entity_id = ANY(CAST(:entities AS text[]))
) responses
WHERE recency = 1
""")


def _grid_is_missing(payload: Mapping, _before: datetime) -> bool:
    from kma import is_missing

    from .export_heads import NOWCAST_REQUIRED_CATEGORIES

    given = {
        item.get("category") for item in payload.get("rows") or ()
        if not is_missing(item.get("obsrValue"))
    }
    return not given >= NOWCAST_REQUIRED_CATEGORIES


def _measured_at(text_value: object) -> datetime | None:
    """에어코리아 관측 시각(한국 시각). 자정은 앞날의 ``24:00``으로 온다."""
    day, _, clock = str(text_value or "").strip().partition(" ")
    try:
        hour, minute = (int(part) for part in clock.split(":"))
        return datetime.fromisoformat(day).replace(tzinfo=KST) + timedelta(
            hours=hour, minutes=minute,
        )
    except ValueError:
        return None


def _station_is_missing(payload: Mapping, before: datetime) -> bool:
    measured = payload.get("measurement") or {}
    if not measured:
        return False
    if all(
        str(measured.get(key) or "-").strip() in {"", "-"}
        for key in ("pm10Value", "pm25Value", "o3Value", "no2Value", "so2Value", "coValue")
    ):
        return True
    # 값이 있어도 만료한 관측을 그대로 되풀이하면 새 값을 주지 않는 것이다.
    measured_at = _measured_at(measured.get("dataTime"))
    return measured_at is not None and measured_at < before


#: 응답은 오지만 새 값이 없을 수 있는 원천의 저장된 응답 종류와 판정. 판정에는 만료 경계도 준다.
_MISSING_CHECKS = {
    "kma_ultra_short_nowcast": ("weather_response", _grid_is_missing),
    "airkorea_realtime_measurement": ("airkorea_station", _station_is_missing),
}


#: 기상청이 빈 응답을 준 격자의 시도에 남는 까닭(``kma_weather``). 빈 응답은 원천 기록에 없다.
NO_DATA_ERROR = "NOT_INGESTED:PROVIDER_NO_DATA"
#: 격자마다 끝난 실행 가운데 마지막 시도의 결과. 격자는 나눠 돌므로 만료 기간만큼 거슬러 본다.
_LAST_ATTEMPTS = text("""
SELECT DISTINCT ON (a.planned_sources->>0) a.planned_sources->>0 AS source_scope, a.error_code
FROM weather_sync_runs r JOIN weather_export_attempts a ON a.run_id = r.run_id
WHERE r.provider = :provider AND r.dataset_key = :dataset
  AND r.started_at >= CAST(:since AS timestamptz) AND r.finished_at IS NOT NULL
  AND a.planned_sources->>0 = ANY(CAST(:scopes AS text[]))
ORDER BY a.planned_sources->>0, r.started_at DESC, a.created_at DESC
""")


def _refused_grids(connection, provider: str, dataset: str, entities, since: datetime) -> set[str]:
    """마지막으로 물었을 때 기상청이 빈 응답을 준 격자."""
    scopes = {
        source_scope_key(provider, dataset, "weather_response", entity): entity
        for entity in entities
    }
    return {
        scopes[row.source_scope] for row in connection.execute(_LAST_ATTEMPTS, {
            "provider": provider, "dataset": dataset, "since": since, "scopes": sorted(scopes),
        }) if row.error_code == NO_DATA_ERROR
    }


#: 이미 끝난 실행에서 찾은 위치의 응답. 없었으면 ``None``이다. ``{run_id: {위치: 응답}}``.
ResponseMemory = dict[str, dict[str, Mapping | None]]


def _repeated_responses(
    connection, provider: str, dataset: str, kind: str, asked: Collection[str],
    now: datetime, before_statement: Callable[[], None], memory: ResponseMemory | None = None,
) -> Iterator[tuple[str, datetime, Mapping]]:
    """위치마다 마지막으로 응답을 받은 실행의 시작 시각과 그 응답.

    한 실행이 관측망 전체를 요청하므로 거의 다 마지막 실행에서 찾는다. 도는 중이거나 실패했거나 일부
    묶음만 받은 실행에는 없을 수 있어, 거기 없던 위치는 앞선 실행에서 찾는다.

    끝난 실행의 응답은 바뀌지 않는다. ``memory``를 주면 한 번 본 실행은 다시 읽지 않아, 새 실행이
    끝났을 때만 그 실행을 읽는다. 도중에 시간 상한에 걸려도 본 데까지는 남아 다음에 이어 간다.
    """
    memory = {} if memory is None else memory
    before_statement()
    runs = connection.execute(_RECENT_RUNS, {
        "provider": provider, "dataset": dataset, "since": now - RECENT_RESPONSES,
    }).all()
    started = {run.run_id: run.started_at for run in runs}
    finished = {run.run_id for run in runs if run.finished_at is not None}
    for run_id in memory.keys() - finished:
        del memory[run_id]
    waiting = set(asked)
    # 최신 실행만 먼저 읽는다. 빠진 측정소 때문에 이전 실행마다 왕복하지 않도록
    # 이후에는 여덟 실행씩 묶고 측정소별 최신 실행에 속한 응답만 받는다.
    run_ids = list(started)
    offset = 0
    while waiting and offset < len(run_ids):
        batch = run_ids[offset:offset + (1 if offset == 0 else _HISTORY_BATCH)]
        # 이미 본 더 새 실행에 응답이 있는 위치는 그보다 앞선 실행에서 찾지 않는다.
        pending, unread = set(waiting), {}
        for run_id in batch:
            known = memory.get(run_id, {})
            unread[run_id] = pending - known.keys()
            pending -= {entity for entity in pending if known.get(entity) is not None}
        found: dict[str, dict[str, Mapping]] = {}
        if any(unread.values()):
            before_statement()
            for run_id, entity, payload in connection.execute(_RUN_RESPONSES, {
                "runs": [run_id for run_id in batch if unread[run_id]], "type": kind,
                "entities": sorted(set().union(*unread.values())),
            }).all():
                found.setdefault(run_id, {})[entity] = payload
        for run_id in batch:
            answers = memory.setdefault(run_id, {}) if run_id in finished else {}
            # 더 새 실행에서 찾은 위치는 이 실행에 있었는지 모르므로 남은 위치만 적는다.
            answers |= {
                entity: found.get(run_id, {}).get(entity) for entity in unread[run_id] & waiting
            }
            for entity in sorted(waiting & answers.keys()):
                if (payload := answers[entity]) is not None:
                    waiting.discard(entity)
                    yield entity, started[run_id], payload
        offset += len(batch)


def _missing_values(
    connection, provider: str, dataset: str, rows, now: datetime,
    before_statement: Callable[[], None] = lambda: None,
    memory: ResponseMemory | None = None,
) -> dict[str, bool]:
    """만료했지만 응답은 최근에도 온 지점마다, 그 응답에 새 필수 값이 없는지.

    기상청은 일부 섬과 해안 격자에 실황을 만들지 않고 결측 표시만 준다. 에어코리아는 측정소가 통신
    장애나 점검이면 값 없이 상태만 주거나 마지막 관측을 되풀이한다. 수집이 끊긴 것이 아니다. 격자를
    지정해 물었는데 기상청이 빈 응답을 준 것도 같다.
    """
    if dataset not in _MISSING_CHECKS and dataset not in ROTATING_DATASETS:
        return {}
    kind, is_empty = _MISSING_CHECKS.get(dataset, ("weather_response", None))
    expiry = source_expiry(dataset)
    asked: dict[str, list] = {}
    for row in rows:
        if now - row.collected_at <= expiry:
            continue
        if kind == "airkorea_station":
            asked.setdefault(row.location_id, []).append(row)
        elif row.nx is not None:
            asked.setdefault(f"grid:{row.nx}:{row.ny}", []).append(row)
    if not asked:
        return {}
    entities = sorted(asked)[:MAX_MISSING_CHECKS]
    found: dict[str, bool] = {}
    if dataset in ROTATING_DATASETS:
        before_statement()
        found |= {
            row.location_id: True
            for entity in _refused_grids(connection, provider, dataset, entities, now - expiry)
            for row in asked[entity]
        }
    if is_empty is None:
        return found
    if kind == "airkorea_station":
        responses = _repeated_responses(
            connection, provider, dataset, kind, entities, now, before_statement, memory,
        )
    else:
        # 격자 응답에는 발표 시각이 들어 있어 회차마다 새로 저장된다.
        before_statement()
        responses = connection.execute(_LAST_RESPONSES, {
            "entities": entities, "provider": provider, "dataset": dataset,
            "type": kind, "since": now - RECENT_RESPONSES,
        })
    for entity, responded_at, payload in responses:
        empty = is_empty(payload, now - expiry)
        found |= {
            row.location_id: empty for row in asked[entity] if responded_at > row.collected_at
        }
    return found


def _cohort_targets(connection, metadata, keys: Collection[tuple[str, str]]) -> dict:
    """최근 회차가 선언한 수집 대상과 순환. 큰 JSON이라 필요한 원천만 읽는다."""
    if not keys:
        return {}
    cohorts = external_cohort_table(metadata)
    return {
        (row.provider, row.dataset_key): row.targets for row in connection.execute(select(
            cohorts.c.provider, cohorts.c.dataset_key, cohorts.c.targets,
        ).where(tuple_(cohorts.c.provider, cohorts.c.dataset_key).in_(sorted(keys))))
    }


def _rotations(targets: dict) -> dict[tuple[str, str], CohortRotation]:
    return {
        key: CohortRotation.of(declared)
        for key, declared in targets.items() if key[1] in ROTATING_DATASETS
    }


def read_location_counts(
    connection, metadata, expected: Collection[tuple[str, str]], *, now: datetime | None = None,
    before_statement: Callable[[], None] = lambda: None,
    memories: dict[tuple[str, str], ResponseMemory] | None = None,
) -> dict[tuple[str, str], LocationCounts]:
    """``(provider, dataset_key)``별 지점 수. 승인이 없는 원천과 꺼진 위치는 뺀다.

    ``before_statement``는 조회마다 먼저 부른다. 호출부가 남은 시간을 상한으로 걸 수 있다.
    되풀이해 세는 호출부는 ``memories``를 이어 넘겨 이미 본 실행의 응답을 다시 읽지 않는다.
    """
    if not expected:
        return {}
    now = now or datetime.now(UTC)
    keys = sorted(expected)
    rows: dict[tuple[str, str], list] = {}
    before_statement()
    for row in connection.execute(_COUNTS, {
        "providers": [provider for provider, _ in keys],
        "datasets": [dataset for _, dataset in keys],
        "limits": [source_max_age(dataset).total_seconds() for _, dataset in keys],
        "rounds": [
            NETWORK_ROUND.total_seconds() if dataset in SDK_NETWORKS else None
            for _, dataset in keys
        ],
        "now": now,
    }):
        rows.setdefault((row.provider, row.dataset_key), []).append(row)
    # 늦은 지점이 있을 때만 순환 상한과 요청 대상을 읽는다.
    before_statement()
    targets = _cohort_targets(connection, metadata, {
        key for key, found in rows.items()
        if key[1] not in SDK_NETWORKS and found[0].location_id is not None
    })
    rotations = _rotations(targets)
    counts = {}
    memories = {} if memories is None else memories
    for key, found in rows.items():
        dataset, rotation = key[1], rotations.get(key)
        late = [row for row in found if row.location_id is not None]
        counts[key] = count_locations(
            dataset, total=found[0].total, newest=found[0].newest, now=now,
            late={row.location_id: LocationTime(
                row.collected_at, row.revised_at,
                (rotation and rotation.max_age(dataset, row.location_id))
                or source_max_age(dataset),
            ) for row in late},
            targets=targets.get(key), rotation=rotation,
            missing=_missing_values(
                connection, *key, late, now, before_statement, memories.setdefault(key, {}),
            ),
            names={row.location_id: row.name for row in late},
        )
    return counts


def read_daily_times(
    connection, metadata, expected: Collection[tuple[str, str]],
) -> dict[tuple[str, str], SourceTimes]:
    """일별 요약을 계산한 원천의 위치별 시각. 아직 요약이 없는 위치는 넣지 않는다.

    승인 시각을 쓰지 않는다. 요약이 멈추면 승인은 새로워도 값은 옛것이다. 꺼진 위치는 뺀다.
    """
    if not expected:
        return {}
    table = export_inventory_table(metadata)
    catalog = metadata.tables["weather_locations"]
    coverage = daily_coverage_table(metadata)
    _heads, generations, *_ = export_head_tables(metadata)
    # 요약 진도에는 dataset_key가 없다. 같은 위치의 같은 namespace 승인으로 잇는다.
    rows = connection.execute(select(
        table.c.provider, table.c.dataset_key, table.c.location_id,
        coverage.c.source_collected_at, coverage.c.generation_id,
        # 지금 승인한 세대로 요약했으면 승인표에 적힌 기준 시각이 그 세대의 것이다.
        case((table.c.generation_id == coverage.c.generation_id, table.c.data_revision_at))
        .label("revised_at"),
    ).select_from(
        table.join(catalog, catalog.c.location_id == table.c.location_id).join(
            coverage, (coverage.c.location_id == table.c.location_id)
            & (coverage.c.namespace == table.c.namespace),
        )
    ).where(
        tuple_(table.c.provider, table.c.dataset_key).in_(sorted(expected)),
        catalog.c.enabled.is_(True),
    ).limit(MAX_INVENTORY_ROWS + 1)).all()
    if len(rows) > MAX_INVENTORY_ROWS:
        raise ExportArtifactError("승인 위치 상한을 넘었습니다.")
    # 위치마다 세대를 JOIN하지 않는다. 앞선 세대로 요약한 것만 기본키로 읽는다.
    revised = {row.generation_id: row.data_revision_at for row in batched_rows(
        connection, lambda keys: select(
            generations.c.generation_id, generations.c.data_revision_at,
        ).where(any_of(generations.c.generation_id, keys)),
        sorted({row.generation_id for row in rows if row.revised_at is None}),
    )}
    rotations = _rotations(_cohort_targets(connection, metadata, {
        (row.provider, row.dataset_key) for row in rows if row.dataset_key in ROTATING_DATASETS
    }))
    found: dict[tuple[str, str], SourceTimes] = {}
    for row in rows:
        key = (row.provider, row.dataset_key)
        rotation = rotations.get(key)
        limit = rotation and rotation.max_age(row.dataset_key, row.location_id)
        times = found.setdefault(key, SourceTimes()).locations
        times[row.location_id] = LocationTime(
            row.source_collected_at,
            # 요약을 만든 세대가 이미 정리됐으면 받은 시각만으로 판단한다.
            row.revised_at or revised.get(row.generation_id, row.source_collected_at),
            limit or source_max_age(row.dataset_key),
        ).earliest(times.get(row.location_id))
    return found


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
    "count_locations", "read_daily_times", "read_location_counts", "read_snapshot_times",
]
