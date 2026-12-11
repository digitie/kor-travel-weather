"""포인터 표를 HOT update가 되는 모양으로 다시 짓는다(ADR-109).

``weather_current_values``는 수집 batch마다 행의 ``value_id``·``known_at``·
``source_record_key``를 새 revision으로 옮긴다. 0051까지는 그 세 열이 기본키(``value_id``)와
색인 다섯 개에 들어 있어 UPDATE가 HOT이 될 수 없었고, 옮길 때마다 색인 8개에 새 항목을 썼다.
2026-12-11 odroid(읽기 전용 조회):
UPDATE 9,274만 번 중 HOT 0, 색인 합 약 15.5 GB(heap 2.5 GB), 포인터 upsert 1,148,827번 × 평균 533 ms
= 612,684초(weather DB 문장 시간의 약 1/3), 포인터 → fact FK 검사 1억 1,900만 번(31,974초), 단기예보
정리가 fact를 지울 때마다 도는 역방향 FK 검사 4,670만 번(6,264초).

바꾸는 것:

- 기본키를 논리 지점 ``(location_id, provider, dataset_key, weather_domain, forecast_style,
  metric_key, target_at)``으로 바꾼다(예전 unique 제약 ``uq_weather_current_values_logical_point``가
  기본키가 된다).
- 포인터 → fact FK(``weather_current_values_value_fkey``와 파티션 사본)를 지운다. 포인터가 가리키는
  fact가 있다는 것은 수집(같은 transaction에서 fact를 먼저 쓴다)·단기예보 정리(같은 transaction에서
  포인터를 먼저 지운다)·야간 정리(파티션을 떼기 전에 만료 포인터를 지운다)가 지킨다. 읽기는 fact가
  없는 포인터를 건너뛴다(ADR-109).
- 색인에서 바뀌는 세 열을 뺀다. ``location_current``·``marker_current``·``marker_forecast``는 대상
  시각까지만, ``location_target``은 ``(location_id, target_at)``. ``known_at_value``(야간 정리
  keyset)는 지우고, 야간 정리는 heap을 TID 범위로 훑는다.
- ``source_record_key``의 NULL을 fact에서 채우고 NOT NULL로 올린다(upsert의 fact 재조회 부속
  조회를 지운다). **가리키는 fact가 없는 포인터는 옮기지 않는다**(키가 있어도).
- fillfactor 50으로 다시 쓰고, 위치·대상 시각 순서로 모은다. NOT NULL 제약 이름은 ``create_all``과
  같게 바꾼다.
- fact 표 ``ix_weather_values_dataset_metric`` 제거는 0053이 이 transaction 뒤에 따로 한다.

배포: 시스템이 아직 내부 시험 단계라 무중단을 목표로 하지 않는다. 표를 새로 쓰는 한 transaction이고
그동안 **포인터 표에만** ACCESS EXCLUSIVE를 쥔다(현재값 읽기·수집이 기다린다. fact 표는 잠그지
않는다). 수집을 drain한 창에서 one-shot migrate로 돌린다. 시간은 행 수에 비례한다 — 로컬 PG 18
tmpfs 297만 행 20초. 운영(915만 행, 비대한 2.5 GB heap, 포인터마다 fact 기본키 확인, 새 표·색인
WAL 약 8~10 GB가 ``max_wal_size`` 2 GB를 넘어 강제 checkpoint, Cortex-A55·NVMe)은 20~50분으로 보고
1시간 창을 잡는다. 새 표·정렬 임시 파일만큼 디스크가 더 든다(운영 약 5 GB, 끝나면 옛 표 약 18 GB가
돌아온다). 실패하면 아무것도 바뀌지 않는다.

downgrade는 0051의 모양(기본키 ``value_id``, unique 논리 지점, 색인 여섯 개, ``NOT VALID`` FK)으로
다시 짓는다. 다음 야간 보존이 FK를 검증한다.
"""

from __future__ import annotations

import sqlalchemy as sa

from alembic import op

revision = "0052_current_pointer_hot"
down_revision = "0051_provider_pointer_index_drop"
branch_labels = None
depends_on = None

TABLE = "weather_current_values"
STAGING = "weather_current_values_0052"
FILLFACTOR = 50
_METRICS = "metric_key IN ('TEMP', 'T1H', 'TMP', 'WEATHER_CODE', 'SKY', 'PTY')"
_CURRENT = _METRICS + " AND forecast_style IN ('observed', 'nowcast')"
_FORECAST = _METRICS + " AND forecast_style IN ('ultra_short', 'short', 'mid')"
_ALERT = (
    "metric_key = 'ALERT' OR weather_domain ILIKE '%alert%' OR weather_domain ILIKE '%warning%'"
    " OR dataset_key ILIKE '%alert%' OR dataset_key ILIKE '%warning%'"
)
_PREFERENCE = "(CASE WHEN forecast_style IN ('observed', 'nowcast') THEN 0 ELSE 1 END)"
_LOGICAL = (
    "location_id, provider, dataset_key, weather_domain, forecast_style, metric_key, target_at"
)
_INCLUDE = "INCLUDE (provider, forecast_style, weather_domain, dataset_key)"

#: 새 모양의 색인(ORM ``WeatherCurrentValueRow``와 같다).
INDEXES = {
    "ix_weather_current_values_location_target": "(location_id, target_at)",
    "ix_weather_current_values_alert_lookup": f"(location_id, target_at DESC) WHERE {_ALERT}",
    "ix_weather_current_values_location_current": (
        f"(location_id, {_PREFERENCE}, target_at DESC)"
    ),
    "ix_weather_current_values_marker_current": (
        f"(location_id, metric_key, target_at DESC) {_INCLUDE} WHERE {_CURRENT}"
    ),
    "ix_weather_current_values_marker_forecast": (
        f"(location_id, metric_key, target_at ASC) {_INCLUDE} WHERE {_FORECAST}"
    ),
}

_TAIL = "known_at DESC NULLS LAST, source_record_key DESC NULLS LAST, value_id DESC"
#: 0051의 모양(downgrade).
OLD_INDEXES = {
    "ix_weather_current_values_location_target": "(location_id, target_at, value_id)",
    "ix_weather_current_values_known_at_value": "(known_at, value_id)",
    "ix_weather_current_values_alert_lookup": f"(location_id, target_at DESC) WHERE {_ALERT}",
    "ix_weather_current_values_location_current": (
        f"(location_id, {_PREFERENCE}, target_at DESC, {_TAIL})"
    ),
    "ix_weather_current_values_marker_current": (
        f"(location_id, metric_key, target_at DESC, {_TAIL}) {_INCLUDE} WHERE {_CURRENT}"
    ),
    "ix_weather_current_values_marker_forecast": (
        f"(location_id, metric_key, target_at ASC, {_TAIL}) {_INCLUDE} WHERE {_FORECAST}"
    ),
}

_COLUMNS = """
    location_id VARCHAR(120) NOT NULL,
    provider VARCHAR(120) NOT NULL,
    dataset_key VARCHAR(160) NOT NULL,
    weather_domain VARCHAR(120) NOT NULL,
    forecast_style VARCHAR(40) NOT NULL,
    metric_key VARCHAR(80) NOT NULL,
    target_at TIMESTAMP WITH TIME ZONE NOT NULL,
    value_id VARCHAR(64) NOT NULL,
    known_at TIMESTAMP WITH TIME ZONE NOT NULL,
    source_record_key VARCHAR(255) {srk_null}
"""
_COPY_COLUMNS = (
    "location_id, provider, dataset_key, weather_domain, forecast_style, metric_key, target_at, "
    "value_id, known_at, source_record_key"
)


def _bound(bind) -> None:
    # 표 전체를 다시 쓰는 한 transaction이다. 문장 상한은 두지 않고(행 수에 비례), lock 대기는
    # 30초까지(수집을 drain한 창에서 돈다 — 그래도 남은 reader가 있으면 30초 뒤 실패하고 아무것도
    # 바뀌지 않는다).
    bind.execute(sa.text("SET LOCAL statement_timeout = 0"))
    bind.execute(sa.text("SET LOCAL lock_timeout = '30s'"))
    bind.execute(sa.text("SET LOCAL maintenance_work_mem = '256MB'"))
    # 위치·대상 시각 순서 정렬(운영 약 900만 행)이 기본 16 MB에서는 디스크로 넘친다.
    bind.execute(sa.text("SET LOCAL work_mem = '256MB'"))


def _rename_not_null(bind) -> None:
    """이름 바꾼 표의 NOT NULL 제약 이름을 ``create_all``과 같은 ``<표>_<열>_not_null``로.

    PostgreSQL 18은 NOT NULL을 이름 있는 제약으로 두고, 표 이름을 바꿔도 제약 이름은 그대로다
    (``weather_current_values_0052_<열>_not_null``). PostgreSQL 16은 이름이 없어 할 일이 없다.
    """
    names = bind.execute(sa.text(
        "SELECT conname FROM pg_constraint WHERE conrelid = to_regclass(:t) AND contype = 'n' "
        "AND left(conname, :n) = :staging"
    ), {"t": TABLE, "n": len(STAGING) + 1, "staging": f"{STAGING}_"}).scalars().all()
    for name in names:
        bind.execute(sa.text(
            f'ALTER TABLE {TABLE} RENAME CONSTRAINT "{name}" TO '
            f'"{TABLE}{name[len(STAGING):]}"'
        ))


def upgrade() -> None:
    bind = op.get_bind()
    _bound(bind)
    # 포인터 표만 잠근다. fact 표 lock은 잡지 않는다(fact 읽기는 계속된다). fact 색인 제거는
    # 이 transaction이 commit된 뒤 0053이 따로 한다.
    bind.execute(sa.text(f"LOCK TABLE {TABLE} IN ACCESS EXCLUSIVE MODE"))
    bind.execute(sa.text(
        f"CREATE TABLE {STAGING} ({_COLUMNS.format(srk_null='NOT NULL')}) "
        f"WITH (fillfactor = {FILLFACTOR})"
    ))
    # fact가 있는 포인터만 옮긴다(FK가 사라지므로 처음부터 fact 없는 포인터를 남기지 않는다,
    # ADR-109). 그 확인은 포인터마다 fact 기본키 하나(실행 시 partition 하나로 좁혀진다)이고, NULL인
    # 정렬 키는 같은 fact에서 채운다(COALESCE는 앞 값이 NULL일 때만 부속 조회를 돈다).
    bind.execute(sa.text(
        f"INSERT INTO {STAGING} ({_COPY_COLUMNS}) "
        f"SELECT {_COPY_COLUMNS} FROM ("
        " SELECT c.location_id, c.provider, c.dataset_key, c.weather_domain, c.forecast_style,"
        " c.metric_key, c.target_at, c.value_id, c.known_at,"
        " COALESCE(c.source_record_key, (SELECT wv.source_record_key FROM weather_values wv"
        "  WHERE wv.value_id = c.value_id AND wv.known_at = c.known_at)) AS source_record_key"
        f" FROM {TABLE} c WHERE EXISTS (SELECT 1 FROM weather_values wv"
        "  WHERE wv.value_id = c.value_id AND wv.known_at = c.known_at)) AS moved "
        "ORDER BY location_id, target_at"
    ))
    # 옛 표와 함께 그 FK(fact·파티션 사본·위치)와 색인이 모두 사라진다.
    bind.execute(sa.text(f"DROP TABLE {TABLE}"))
    bind.execute(sa.text(f"ALTER TABLE {STAGING} RENAME TO {TABLE}"))
    _rename_not_null(bind)
    bind.execute(sa.text(
        f"ALTER TABLE {TABLE} ADD CONSTRAINT weather_current_values_pkey PRIMARY KEY ({_LOGICAL})"
    ))
    bind.execute(sa.text(
        f"ALTER TABLE {TABLE} ADD CONSTRAINT weather_current_values_location_id_fkey "
        "FOREIGN KEY (location_id) REFERENCES weather_locations (location_id) ON DELETE RESTRICT"
    ))
    for name, definition in INDEXES.items():
        bind.execute(sa.text(f"CREATE INDEX {name} ON {TABLE} {definition}"))
    bind.execute(sa.text(f"ANALYZE {TABLE}"))


def downgrade() -> None:
    bind = op.get_bind()
    _bound(bind)
    bind.execute(sa.text(f"LOCK TABLE {TABLE} IN ACCESS EXCLUSIVE MODE"))
    bind.execute(sa.text(f"CREATE TABLE {STAGING} ({_COLUMNS.format(srk_null='')})"))
    bind.execute(sa.text(
        f"INSERT INTO {STAGING} ({_COPY_COLUMNS}) SELECT {_COPY_COLUMNS} FROM {TABLE} "
        "ORDER BY value_id"
    ))
    bind.execute(sa.text(f"DROP TABLE {TABLE}"))
    bind.execute(sa.text(f"ALTER TABLE {STAGING} RENAME TO {TABLE}"))
    _rename_not_null(bind)
    bind.execute(sa.text(
        f"ALTER TABLE {TABLE} ADD CONSTRAINT weather_current_values_pkey PRIMARY KEY (value_id)"
    ))
    bind.execute(sa.text(
        f"ALTER TABLE {TABLE} ADD CONSTRAINT uq_weather_current_values_logical_point "
        f"UNIQUE ({_LOGICAL})"
    ))
    bind.execute(sa.text(
        f"ALTER TABLE {TABLE} ADD CONSTRAINT weather_current_values_location_id_fkey "
        "FOREIGN KEY (location_id) REFERENCES weather_locations (location_id) ON DELETE RESTRICT"
    ))
    # 0051까지의 코드는 다음 야간 보존에서 NOT VALID FK를 검증한다(``_validate_fact_foreign_keys``).
    bind.execute(sa.text(
        f"ALTER TABLE {TABLE} ADD CONSTRAINT weather_current_values_value_fkey "
        "FOREIGN KEY (value_id, known_at) REFERENCES weather_values (value_id, known_at) "
        "ON DELETE RESTRICT NOT VALID"
    ))
    for name, definition in OLD_INDEXES.items():
        bind.execute(sa.text(f"CREATE INDEX {name} ON {TABLE} {definition}"))
    bind.execute(sa.text(f"ANALYZE {TABLE}"))
