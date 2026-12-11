# ruff: noqa: E501  -- 합성 자료 SQL은 한 줄 문장이 읽기 쉽다.
"""``weather_daily_summaries`` 측정용 합성 자료 — 운영 표의 모양(2026-12-11 odroid)을 따른다.

운영: 위치 1,450곳 × 약 32일 × 3구간 = 약 12만 4천 행, heap 235 MB(행당 약 1.9 KB). ``summary``
평균 336 B, ``hourly_winners`` 평균 1,080 B(``pg_stats.avg_width``). 요약 publisher가 하루치를 위치마다
차례로 넣고, 그 날 구간이 끝날 때까지 같은 행을 여러 번 다시 쓴다(``refresh_daily_summaries``).
그래서 한 위치의 행들은 heap에 흩어진다.

사용: ``python generate_summaries.py <database_url> [locations] [days] [rewrites]``.
"""

from __future__ import annotations

import sys
import time

from sqlalchemy import create_engine, text

#: 시간 6개 × 값 4~5개의 winner. 운영 평균(1,080 B)에 가깝게.
_WINNERS = (
    "(SELECT json_object_agg(lpad(h::text, 2, '0'), json_build_object("
    "'temp', json_build_object('value', ((h * 7 + s) % 300 / 10.0)::text, 'provider', 'python-kma-api', 'rank', 1, 'known_at', '2026-12-01T00:00:00+00:00'),"
    "'humidity', json_build_object('value', ((h * 3 + s) % 100)::text, 'provider', 'python-kma-api', 'rank', 1),"
    "'wind', json_build_object('value', ((h + s) % 90 / 10.0)::text, 'provider', 'python-kma-api', 'rank', 1),"
    "'sky', json_build_object('value', ((h + s) % 4 + 1)::text, 'provider', 'python-kma-api', 'rank', 2)))"
    " FROM generate_series(1, 6) AS h)"
)
_SUMMARY = (
    "json_build_object('location_id', l, 'date', d::text, 'slot', slot, 'temp_min', (s % 100) / 10.0,"
    " 'temp_max', (s % 300) / 10.0, 'temp_avg', (s % 200) / 10.0, 'humidity_avg', (s % 100) * 1.0,"
    " 'precip_sum_mm', NULL, 'precip_occurred', false, 'sky_code', s % 4 + 1,"
    " 'wind_speed_avg', (s % 90) / 10.0, 'sample_count', 6, 'source_providers',"
    " json_build_array('python-kma-api', 'python-krforest-api'), 'partial', false)"
)


def main(database_url: str, locations: int, days: int, rewrites: int) -> None:
    engine = create_engine(database_url)
    started = time.monotonic()
    with engine.begin() as connection:
        connection.execute(text("TRUNCATE weather_daily_summaries"))
    for day in range(days):
        with engine.begin() as connection:
            # 하루치를 위치 순서로 넣고(publisher tick), 그 날의 행을 몇 번 다시 쓴다.
            params = {"day": day, "days": days, "n": locations}
            connection.execute(text(
                "INSERT INTO weather_daily_summaries (location_id, date, slot, summary, hourly_winners, updated_at) "
                "SELECT l, d, slot, " + _SUMMARY + ", " + _WINNERS + ", now() FROM ("
                " SELECT 'bench-' || lpad(i::text, 5, '0') AS l, current_date - CAST(:days AS int) + CAST(:day AS int) AS d,"
                " slot, abs(hashtext(i::text || slot || CAST(:day AS text))) AS s"
                " FROM generate_series(1, CAST(:n AS int)) AS i CROSS JOIN unnest(ARRAY['morning', 'noon', 'evening']) AS slot) AS g"
            ), params)
            for rewrite in range(rewrites):
                connection.execute(text(
                    "UPDATE weather_daily_summaries SET summary = (summary::jsonb || jsonb_build_object('sample_count', CAST(:r AS int)))::json, "
                    "hourly_winners = (hourly_winners::jsonb || jsonb_build_object('r', CAST(:r AS int)))::json, updated_at = now() "
                    "WHERE date = current_date - CAST(:days AS int) + CAST(:day AS int)"
                ), {**params, "r": rewrite})
    with engine.connect() as connection:
        connection = connection.execution_options(isolation_level="AUTOCOMMIT")
        connection.execute(text("VACUUM ANALYZE weather_daily_summaries"))
        row = connection.execute(text(
            "SELECT count(*), pg_size_pretty(pg_relation_size('weather_daily_summaries')), "
            "pg_size_pretty(pg_total_relation_size('weather_daily_summaries')) FROM weather_daily_summaries"
        )).one()
    print(f"rows={row[0]:,} heap={row[1]} total={row[2]} in {time.monotonic() - started:.0f}s")


if __name__ == "__main__":
    main(
        sys.argv[1],
        int(sys.argv[2]) if len(sys.argv) > 2 else 1450,
        int(sys.argv[3]) if len(sys.argv) > 3 else 32,
        int(sys.argv[4]) if len(sys.argv) > 4 else 3,
    )
