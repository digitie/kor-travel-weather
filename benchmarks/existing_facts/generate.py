# ruff: noqa: E501  -- 합성 자료 SQL은 한 줄 문장이 읽기 쉽다.
"""재수집 확인(``_existing_facts_session``) 측정용 fact 표를 만든다 — 운영 단기예보 모양을 줄인 축척.

운영(2026-12-12 odroid)은 일별 파티션마다 약 500만 행, 기본키 약 450 MB(shared_buffers 768 MB)이고 KMA
단기예보 원천 하나가 약 1,550행·평균 1.6위치를 낸다. 여기서는 하루 약 120만 행 × 8일, 원천 하나 =
(격자, 발표) 하나에 위치 1~2곳 × 12 metric × 80 대상 시각으로 만든다. ``value_id``는 운영처럼 무작위
hash이고, 한 원천의 행은 한 문장으로 이어서 넣는다(운영 COPY와 같은 heap 이웃).

사용: ``python generate.py <database_url> [locations] [days]``. ``alembic upgrade head`` 뒤에 한다.
기본키가 shared_buffers보다 몇 배 크도록 서버를 ``shared_buffers=128MB``로 띄운다.
"""

from __future__ import annotations

import sys
import time
from datetime import UTC, datetime, timedelta

from sqlalchemy import create_engine, text

from kortravelweather.partitions import ensure_default_partition, ensure_partitions

#: 측정이 같은 자료를 다시 만들 수 있게 "지금"을 고정한다(KST 2026-12-11 18:00).
NOW = datetime(2026, 12, 11, 9, 0, tzinfo=UTC)
METRICS = ("TMP", "SKY", "PTY", "POP", "PCP", "REH", "SNO", "WSD", "VEC", "UUU", "VVV", "WAV")
TARGETS = 80
ISSUES_PER_DAY = 8


def main(database_url: str, locations: int, days: int) -> None:
    engine = create_engine(database_url)
    started = time.monotonic()
    first_day = NOW - timedelta(days=days)
    with engine.begin() as connection:
        ensure_default_partition(connection)
        ensure_partitions(
            connection, start=(first_day - timedelta(days=1)).date(),
            end=(NOW + timedelta(days=3)).date(),
        )
        # 앞 60%는 두 위치가 한 격자(원천)를 나눠 쓴다: 원천당 평균 1.6위치.
        paired = int(locations * 0.6) // 2 * 2
        connection.execute(text(
            "INSERT INTO weather_locations (location_id, name, latitude, longitude, nx, ny, "
            "enabled, metadata, created_at, updated_at) "
            "SELECT 'bench-' || lpad(i::text, 5, '0'), 'bench ' || i, 34 + (i % 80) * 0.1, "
            "126 + (i / 80) * 0.1, CASE WHEN i <= :paired THEN (i + 1) / 2 ELSE i END, 100, true, "
            "'{}', CAST(:now AS timestamptz), CAST(:now AS timestamptz) "
            "FROM generate_series(1, :n) AS i ON CONFLICT DO NOTHING"
        ), {"n": locations, "now": NOW, "paired": paired})
    issues = days * ISSUES_PER_DAY
    for issue in range(issues):
        fetched = first_day + timedelta(hours=3 * issue, minutes=7)
        with engine.begin() as connection:
            connection.execute(text("SET LOCAL synchronous_commit = off"))
            connection.execute(text(
                "INSERT INTO weather_source_records (source_record_key, provider, dataset_key, "
                "source_entity_type, source_entity_id, raw_payload_hash, payload, fetched_at, "
                "imported_at) "
                "SELECT DISTINCT 'sr_' || md5(l.nx::text || ':' || CAST(:fetched AS text)), 'python-kma-api', "
                "'kma_short_forecast', 'bench_grid', l.nx::text, md5(l.nx::text || CAST(:fetched AS text)), "
                "'{}'::jsonb, CAST(:fetched AS timestamptz), CAST(:fetched AS timestamptz) "
                "FROM weather_locations l WHERE l.location_id LIKE 'bench-%'"
            ), {"fetched": fetched})
            # 원천(격자) 순 → 위치 순 → metric·대상 순으로 넣는다. 한 원천의 행이 heap에서 이웃한다.
            connection.execute(text(
                "INSERT INTO weather_values (value_id, location_id, provider, dataset_key, "
                "weather_domain, forecast_style, metric_key, value_number, unit, issued_at, valid_at, "
                "target_at, known_at, normalization_version, payload, collected_at, source_record_key) "
                "SELECT 'wv_' || md5(l.location_id || m.metric || t.target_at::text || CAST(:fetched AS text)), "
                "l.location_id, 'python-kma-api', 'kma_short_forecast', 'kma_short_forecast', 'short', m.metric, "
                "(abs(hashtext(l.location_id || m.metric || t.target_at::text)) % 400) / 10.0, 'u', "
                "CAST(:fetched AS timestamptz) - interval '7 minutes', t.target_at, t.target_at, "
                "CAST(:fetched AS timestamptz), 'bench', "
                "jsonb_build_object('category', m.metric, 'fcstValue', '12.5', 'baseDate', '20261211', "
                "'baseTime', '0500', 'fcstDate', to_char(t.target_at, 'YYYYMMDD'), "
                "'fcstTime', to_char(t.target_at, 'HH24MI'), 'nx', l.nx, 'ny', l.ny), "
                "CAST(:fetched AS timestamptz), 'sr_' || md5(l.nx::text || ':' || CAST(:fetched AS text)) "
                "FROM weather_locations l CROSS JOIN unnest(CAST(:metrics AS text[])) WITH ORDINALITY AS m(metric, mo) "
                "CROSS JOIN LATERAL (SELECT date_trunc('hour', CAST(:fetched AS timestamptz)) + (g + 1) * interval '1 hour' "
                " AS target_at FROM generate_series(0, :targets - 1) g) t "
                "WHERE l.location_id LIKE 'bench-%' ORDER BY l.nx, l.location_id, m.mo, t.target_at"
            ), {"fetched": fetched, "metrics": list(METRICS), "targets": TARGETS})
        if issue % ISSUES_PER_DAY == ISSUES_PER_DAY - 1:
            print(f"day {issue // ISSUES_PER_DAY + 1}/{days}: {time.monotonic() - started:.0f}s", flush=True)
    with engine.connect() as connection:
        connection = connection.execution_options(isolation_level="AUTOCOMMIT")
        connection.execute(text("VACUUM ANALYZE weather_values"))
        connection.execute(text("VACUUM ANALYZE weather_source_records"))
        counts = connection.execute(text(
            "SELECT (SELECT count(*) FROM weather_values), "
            "(SELECT pg_size_pretty(sum(pg_relation_size(relid))) FROM pg_partition_tree('weather_values')), "
            "(SELECT pg_size_pretty(sum(pg_relation_size(i.indexrelid))) FROM pg_inherits h "
            " JOIN pg_index i ON i.indrelid = h.inhrelid AND i.indisprimary "
            " WHERE h.inhparent = 'weather_values'::regclass), "
            "(SELECT pg_size_pretty(sum(pg_relation_size(c.oid))) FROM pg_class c "
            " WHERE c.relname LIKE 'weather_values%source_record_key%')"
        )).one()
    print(f"facts={counts[0]:,} heap={counts[1]} pkey={counts[2]} source_idx={counts[3]} "
          f"in {time.monotonic() - started:.0f}s")


if __name__ == "__main__":
    main(
        sys.argv[1],
        int(sys.argv[2]) if len(sys.argv) > 2 else 160,
        int(sys.argv[3]) if len(sys.argv) > 3 else 8,
    )
