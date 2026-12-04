"""읽기 전용 점검: 저장된 fact의 ``value_id``가 그 행의 identity 열 hash와 같은가(ADR-108).

fact 표는 identity 열 unique 제약 없이 기본키 ``(value_id, known_at)``로 중복을 막는다. 그 동치는
"``value_id`` = 저장된 identity 열의 ``WeatherValue.identity_key``"에 기댄다. 이 점검은 파티션마다
행 일부를 표본으로 읽어 그 등식을 다시 계산한다. 어긋난 행이 있으면 그 행과 identity가 같은 다른
행을 기본키가 막지 못한다 — 0050 배포 전에 확인한다(``scripts/weather_values_identity_audit.py``).

표본은 ``TABLESAMPLE SYSTEM``(블록 일부만 읽는다)으로 뽑고, 작은 파티션이라 모자라면 앞쪽 행으로
채운다. 전체 훑기는 하지 않는다. transaction은 READ ONLY다.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from sqlalchemy import text
from sqlalchemy.engine import Connection

from .models import ForecastStyle, WeatherValue
from .partitions import existing_partitions

_COLUMNS = (
    "value_id, location_id, provider, dataset_key, weather_domain, forecast_style, "
    "metric_key, target_at, source_record_key"
)
#: 표본 문장 상한. 블록 일부만 읽으므로 넉넉하다.
AUDIT_STATEMENT_TIMEOUT = "60s"


@dataclass
class PartitionAudit:
    partition: str
    sampled: int = 0
    #: 어긋난 행의 ``value_id``(앞쪽 몇 개).
    mismatched: list[str] = field(default_factory=list)
    mismatch_count: int = 0


def recomputed_value_id(row) -> str:
    """저장된 identity 열로 다시 계산한 ``value_id``(쓰기 길과 같은 함수)."""
    value = WeatherValue.model_construct(
        location_id=row.location_id,
        provider=row.provider,
        dataset_key=row.dataset_key,
        weather_domain=row.weather_domain,
        forecast_style=ForecastStyle(row.forecast_style),
        metric_key=row.metric_key,
        target_at=row.target_at,
        source_record_key=row.source_record_key,
    )
    return value.identity_key()


def audit_value_ids(
    connection: Connection, *, per_partition: int = 200, sample_percent: float = 0.5,
) -> list[PartitionAudit]:
    """파티션마다 최대 ``per_partition``행을 읽어 ``value_id``를 다시 계산해 비교한다."""
    connection.execute(text("SET TRANSACTION READ ONLY"))
    connection.execute(text(f"SET LOCAL statement_timeout = '{AUDIT_STATEMENT_TIMEOUT}'"))
    results: list[PartitionAudit] = []
    for partition, _day in existing_partitions(connection):
        rows = connection.execute(text(
            f"SELECT {_COLUMNS} FROM {partition} TABLESAMPLE SYSTEM (:percent) LIMIT :limit"
        ), {"percent": sample_percent, "limit": per_partition}).all()
        if len(rows) < per_partition:
            seen = {row.value_id for row in rows}
            rows += [
                row for row in connection.execute(text(
                    f"SELECT {_COLUMNS} FROM {partition} LIMIT :limit"
                ), {"limit": per_partition}).all()
                if row.value_id not in seen
            ][: per_partition - len(rows)]
        audit = PartitionAudit(partition=partition, sampled=len(rows))
        for row in rows:
            if recomputed_value_id(row) != row.value_id:
                audit.mismatch_count += 1
                if len(audit.mismatched) < 5:
                    audit.mismatched.append(row.value_id)
        results.append(audit)
    return results
