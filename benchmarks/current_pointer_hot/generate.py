# ruff: noqa: E501  -- 합성 자료 SQL은 한 줄 문장이 읽기 쉽다.
"""0052(ADR-109) 쓰기 경로 측정용 합성 자료를 만든다 — 운영 포인터 표의 모양을 줄인 축척.

운영(2026-12-11 odroid) 포인터 표는 위치 1,453곳·약 915만 행(위치당 약 6,300행)이고, 행의 약 45%가
KMA 단기예보, 31%가 초단기예보다. 여기서는 위치 수만 줄이고 위치당 모양(제공처·형식·metric·대상
시각 수)은 운영 표본 비율에 맞춘다. 포인터마다 그 fact 하나를 만든다(포인터 FK가 있는 0051 schema).

사용: ``python generate.py <database_url> <locations>``. ``alembic upgrade
0051_provider_pointer_index_drop``을 먼저 한다. 같은 인자면 같은 자료를 만든다(``now``는 고정).
"""

from __future__ import annotations

import sys
import time
from datetime import UTC, datetime, timedelta

from sqlalchemy import create_engine, text

from kortravelweather.partitions import ensure_default_partition, ensure_partitions

#: 측정이 같은 자료를 다시 만들 수 있게 "지금"을 고정한다(KST 2026-12-11 18:00).
NOW = datetime(2026, 12, 11, 9, 0, tzinfo=UTC)

#: (provider, dataset_key, weather_domain, forecast_style, metrics, 대상 시각 수, 첫 대상의 now 기준
#:  시간, known_at 규칙). 위치당 약 6,100행.
SHAPES = (
    ("python-kma-api", "kma_short_forecast", "kma_short_forecast", "short",
     ("TMP", "SKY", "PTY", "POP", "PCP", "REH", "SNO", "WSD", "VEC", "UUU", "VVV", "WAV"),
     240, -168, "forecast"),
    ("python-kma-api", "kma_ultra_short_forecast", "kma_ultra_short_forecast", "ultra_short",
     ("T1H", "SKY", "PTY", "RN1", "REH", "UUU", "VVV", "VEC", "WSD", "LGT"),
     170, -166, "forecast"),
    ("python-kma-api", "kma_ultra_short_nowcast", "kma_ultra_short_nowcast", "nowcast",
     ("T1H", "PTY", "RN1", "REH", "UUU", "VVV", "VEC", "WSD"), 55, -54, "observed"),
    ("python-airkorea-api", "airkorea_realtime_measurement", "air_quality", "observed",
     ("PM10", "PM25", "O3", "NO2", "CO", "SO2", "KHAI"), 62, -61, "observed"),
    ("openweathermap", "openweathermap_forecast", "weather", "short",
     ("TEMP", "WEATHER_CODE", "HUMIDITY", "WIND", "PRECIP", "PRESSURE"), 40, -3, "forecast"),
    ("weatherapi", "weatherapi_forecast", "weather", "short",
     ("TEMP", "WEATHER_CODE", "HUMIDITY", "WIND", "PRECIP", "PRESSURE"), 40, -3, "forecast"),
    ("openweathermap", "openweathermap_current", "weather", "observed",
     ("TEMP", "WEATHER_CODE", "HUMIDITY", "WIND", "PRECIP", "PRESSURE"), 15, -14, "observed"),
    ("weatherapi", "weatherapi_current", "weather", "observed",
     ("TEMP", "WEATHER_CODE", "HUMIDITY", "WIND", "PRECIP", "PRESSURE"), 15, -14, "observed"),
    ("python-kma-api", "kma_weather_alerts", "weather_alert", "observed", ("ALERT",), 30, -30,
     "alert"),
)


def main(database_url: str, locations: int) -> None:
    engine = create_engine(database_url)
    started = time.monotonic()
    with engine.begin() as connection:
        ensure_default_partition(connection)
        ensure_partitions(
            connection, start=(NOW - timedelta(days=12)).date(),
            end=(NOW + timedelta(days=7)).date(),
        )
        connection.execute(text(
            "INSERT INTO weather_locations (location_id, name, latitude, longitude, nx, ny, "
            "enabled, metadata, created_at, updated_at) "
            "SELECT 'bench-' || lpad(i::text, 5, '0'), 'bench ' || i, 34 + (i % 80) * 0.1, "
            "126 + (i / 80) * 0.1, 50 + i % 100, 100 + i / 100, true, '{}', CAST(:now AS timestamptz), CAST(:now AS timestamptz) "
            "FROM generate_series(1, :n) AS i ON CONFLICT DO NOTHING"
        ), {"n": locations, "now": NOW})
    for provider, dataset, domain, style, metrics, targets, first, rule in SHAPES:
        with engine.begin() as connection:
            connection.execute(text("SET LOCAL synchronous_commit = off"))
            # 위치·dataset마다 발표 하나 = 원천 하나(행 수가 작아 lineage 색인이 운영보다 가볍다).
            connection.execute(text(
                "INSERT INTO weather_source_records (source_record_key, provider, dataset_key, "
                "source_entity_type, source_entity_id, raw_payload_hash, payload, fetched_at, "
                "imported_at) "
                "SELECT 'sr_bench_' || md5(l.location_id || CAST(:dataset AS text)), CAST(:provider AS text), CAST(:dataset AS text), "
                "'weather_response', l.location_id, md5(l.location_id || CAST(:dataset AS text) || 'h'), "
                "jsonb_build_object('bench', l.location_id), CAST(:fetched AS timestamptz), CAST(:fetched AS timestamptz) "
                "FROM weather_locations l WHERE l.location_id LIKE 'bench-%' "
                "ON CONFLICT DO NOTHING"
            ), {"provider": provider, "dataset": dataset,
                "fetched": NOW - timedelta(days=8)})
            # known_at: 예보는 대상 시각 1~3시간 전 발표(미래 대상은 지금 1~3시간 전), 관측은 대상
            # 10분 뒤, 특보는 발표 2시간 뒤.
            known = {
                "forecast": "least(t.target_at - interval '1 hour', CAST(:now AS timestamptz) - interval '1 hour') "
                            "- (abs(hashtext(l.location_id || m.metric)) % 120) * interval '1 minute'",
                "observed": "t.target_at + interval '10 minutes'",
                "alert": "t.target_at + interval '2 hours'",
            }[rule]
            connection.execute(text(
                "INSERT INTO weather_values (value_id, location_id, provider, dataset_key, "
                "weather_domain, forecast_style, metric_key, value_number, value_text, unit, "
                "issued_at, valid_at, valid_from, valid_until, observed_at, target_at, known_at, "
                "normalization_version, payload, collected_at, source_record_key) "
                "SELECT v.value_id, v.location_id, CAST(:provider AS text), CAST(:dataset AS text), CAST(:domain AS text), CAST(:style AS text), v.metric, "
                "v.number, v.txt, 'u', v.known_at - interval '30 minutes', "
                "CASE WHEN CAST(:style AS text) IN ('short', 'ultra_short') THEN v.target_at END, "
                "CASE WHEN CAST(:rule AS text) = 'alert' THEN v.target_at END, "
                "CASE WHEN CAST(:rule AS text) = 'alert' THEN v.target_at + interval '12 hours' END, "
                "CASE WHEN CAST(:style AS text) IN ('observed', 'nowcast') THEN v.target_at END, "
                "v.target_at, v.known_at, 'bench', "
                "jsonb_build_object('category', v.metric, 'fcstValue', v.number::text), "
                "v.known_at, 'sr_bench_' || md5(v.location_id || CAST(:dataset AS text)) "
                "FROM ("
                " SELECT md5(l.location_id || CAST(:dataset AS text) || m.metric || t.target_at::text) "
                "  || md5(t.target_at::text || m.metric) AS value_id, "
                " l.location_id, m.metric, t.target_at, " + known + " AS known_at, "
                " CASE WHEN m.metric <> 'ALERT' THEN (abs(hashtext(l.location_id || m.metric "
                "  || t.target_at::text)) % 400) / 10.0 END AS number, "
                " CASE WHEN m.metric = 'ALERT' THEN 'heavy_rain_advisory' END AS txt "
                " FROM weather_locations l CROSS JOIN unnest(CAST(:metrics AS text[])) AS m(metric) "
                " CROSS JOIN LATERAL (SELECT date_trunc('hour', CAST(:now AS timestamptz)) + (CAST(:first AS int) + g) "
                "  * CASE WHEN CAST(:rule AS text) = 'alert' THEN interval '5 hours' ELSE interval '1 hour' END "
                "  AS target_at FROM generate_series(0, CAST(:targets AS int) - 1) g) t "
                " WHERE l.location_id LIKE 'bench-%') AS v"
            ), {"provider": provider, "dataset": dataset, "domain": domain, "style": style,
                "metrics": list(metrics), "targets": targets, "first": first, "now": NOW,
                "rule": rule})
            connection.execute(text(
                "INSERT INTO weather_current_values (value_id, location_id, provider, dataset_key, "
                "weather_domain, forecast_style, metric_key, target_at, known_at, "
                "source_record_key) "
                "SELECT value_id, location_id, provider, dataset_key, weather_domain, "
                "forecast_style, metric_key, target_at, known_at, source_record_key "
                "FROM weather_values WHERE dataset_key = CAST(:dataset AS text) AND location_id LIKE 'bench-%'"
            ), {"dataset": dataset})
        print(f"{dataset}: {time.monotonic() - started:.0f}s", flush=True)
    with engine.connect() as connection:
        connection = connection.execution_options(isolation_level="AUTOCOMMIT")
        connection.execute(text("VACUUM ANALYZE"))
        counts = connection.execute(text(
            "SELECT (SELECT count(*) FROM weather_current_values), "
            "(SELECT count(*) FROM weather_values), "
            "pg_size_pretty(pg_relation_size('weather_current_values')), "
            "pg_size_pretty(pg_indexes_size('weather_current_values'))"
        )).one()
    print(f"pointers={counts[0]:,} facts={counts[1]:,} heap={counts[2]} indexes={counts[3]} "
          f"in {time.monotonic() - started:.0f}s")


if __name__ == "__main__":
    main(sys.argv[1], int(sys.argv[2]))
