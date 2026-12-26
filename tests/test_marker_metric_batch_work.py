"""종류별 지도 조회가 대표값 대신 전체 metric 이력을 읽지 않는지 검증한다."""
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

from sqlalchemy import text
from sqlalchemy.dialects import postgresql

from kortravelweather.models import WeatherLocation, WeatherValue
from kortravelweather.repository import WeatherRepository


def test_marker_metric_batch_reads_only_indexed_representatives(weather_test_database_url):
    repo = WeatherRepository(weather_test_database_url)
    repo.create_schema()
    now = datetime.now(UTC)
    ids = [f"metric-work-{i}" for i in range(6)]
    values = []
    for location in ids:
        repo.upsert_location(WeatherLocation(location_id=location, name=location,
                                            latitude=37, longitude=127))
        repo.record_source(source_record_key=location, provider="fixture", dataset_key="weather",
                           source_entity_type="response", source_entity_id=location, payload={},
                           fetched_at=now)
        for minute in range(24):
            for metric in ["TEMP", "T1H", "SKY"]:
                values.append(WeatherValue(
                    location_id=location, provider="fixture", dataset_key="weather",
                    weather_domain="weather", forecast_style="observed", metric_key=metric,
                    value_number=minute, target_at=now-timedelta(minutes=minute), known_at=now,
                    source_record_key=location,
                ))
    repo.upsert_values(values)
    statements = []

    class Capture:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def execute(self, statement):
            statements.append(statement)
            return SimpleNamespace(all=lambda: [])

    fake = WeatherRepository.__new__(WeatherRepository)
    fake._session_factory = Capture
    fake.marker_values_many(ids, kinds=["observed"], now=now)
    assert len(statements) == 1
    sql = str(statements[0].compile(dialect=postgresql.dialect(),
                                    compile_kwargs={"literal_binds": True}))
    with repo.engine.connect() as connection:
        plan = connection.execute(text("EXPLAIN (ANALYZE, FORMAT JSON) " + sql)).scalar_one()

    def scans(value):
        if isinstance(value, dict):
            if value.get("Relation Name") == "weather_current_values":
                yield value
            for child in value.values():
                yield from scans(child)
        elif isinstance(value, list):
            for child in value:
                yield from scans(child)

    observed = list(scans(plan))
    examined = sum((item["Actual Rows"] + item.get("Rows Removed by Filter", 0))
                   * item["Actual Loops"] for item in observed)
    assert observed and examined <= len(ids) * 6, (
        f"종류 마커가 대표 대신 이력을 읽었습니다: examined={examined}, locations={len(ids)}"
    )
    assert all(item.get("Index Name") == "ix_weather_current_values_marker_current"
               for item in observed)
    result = repo.marker_values_many(ids, kinds=["observed"], now=now)
    assert set(result) == set(ids)
    assert all([r.metric_key for r in rows] == ["TEMP", "T1H", "SKY"]
               and all(r.value_number == 0 for r in rows) for rows in result.values())
    repo.engine.dispose()


def test_sixty_location_kind_batches_preserve_provider_and_alert_results(
    weather_test_database_url,
):
    """60지점·선택 제공처 없음/부재/오래된 값·장기 특보를 실제 PG로 조회한다."""
    import re
    from time import perf_counter

    from psycopg import sql as pgsql
    from sqlalchemy.dialects.postgresql.psycopg import PGDialect_psycopg

    repo = WeatherRepository(weather_test_database_url)
    repo.create_schema()
    now = datetime(2026, 10, 27, 0, tzinfo=UTC)
    ids = [f"batch-work-{i}" for i in range(60)]
    for location in ids:
        repo.upsert_location(WeatherLocation(location_id=location, name=location,
                                            latitude=37, longitude=127))
    repo.record_source(source_record_key="batch-work", provider="fixture", dataset_key="weather",
                       source_entity_type="response", source_entity_id="fixture", payload={},
                       fetched_at=now)
    with repo.engine.begin() as connection:
        # 대량 fixture 적재의 FK 내부 계획에 생기는 JIT 비용은 조회 측정과 분리한다.
        connection.exec_driver_sql("SET LOCAL jit=off")
        connection.exec_driver_sql("SET LOCAL statement_timeout=30000")
        connection.execute(text("""
            INSERT INTO weather_values
            (value_id,location_id,provider,dataset_key,weather_domain,forecast_style,metric_key,
             value_number,target_at,known_at,collected_at,normalization_version,source_record_key)
            SELECT 'batch-'||l||'-'||style||'-'||metric||'-'||slot,
                   'batch-work-'||l,
                   CASE WHEN slot=79 THEN 'selected' ELSE 'other' END,
                   'weather','weather',style,metric,slot,
                   :now + (CASE WHEN style='observed' THEN -slot ELSE slot END)*interval '1 hour',
                   :now,:now,'fixture','batch-work'
            FROM generate_series(0,59) l CROSS JOIN generate_series(0,79) slot
            CROSS JOIN unnest(ARRAY['observed','short']) style
            CROSS JOIN unnest(ARRAY['TEMP','T1H','TMP','WEATHER_CODE','SKY','PTY']) metric
        """), {"now": now})
        # FK를 유지한 같은 57,600행을 적재하되 한 statement를 한 지점(960행)으로 제한한다.
        # CI의 10지점(9,600행) 적재가 FK 검사 중 30초를 넘었으며 조회 예산은 그대로 둔다.
        # known_at 조건은 source fact의 파티션을 한정하며 이후 조회 측정에는 적용하지 않는다.
        inserted = 0
        for location in ids:
            result = connection.execute(text("""
                INSERT INTO weather_current_values
                (value_id,location_id,provider,dataset_key,weather_domain,forecast_style,
                 metric_key,target_at,known_at,source_record_key)
                SELECT value_id,location_id,provider,dataset_key,weather_domain,forecast_style,
                       metric_key,target_at,known_at,source_record_key FROM weather_values
                WHERE known_at=:now AND location_id=ANY(:locations)
            """), {"now": now, "locations": [location]})
            inserted += result.rowcount
        assert inserted == 60 * 80 * 2 * 6
        connection.exec_driver_sql("ANALYZE weather_current_values")
        connection.exec_driver_sql("ANALYZE weather_values")
    statistics = []
    for kind in ("observed", "short"):
        for provider in (None, ["missing"], ["selected"], ["selected", "missing"]):
            statements = []

            class Capture:
                def __enter__(self):
                    return self

                def __exit__(self, *args):
                    pass

                def execute(self, statement, statements=statements):
                    statements.append(statement)
                    return SimpleNamespace(all=lambda: [])

            fake = WeatherRepository.__new__(WeatherRepository)
            fake._session_factory = Capture
            fake.marker_values_many(ids, kinds=[kind], providers=provider, now=now)
            compiled = statements[0].compile(dialect=PGDialect_psycopg(),
                                             compile_kwargs={"render_postcompile": True})
            names, kinds = [], {}

            def positional(match, names=names, kinds=kinds):
                name, datatype = match.groups()
                if name not in kinds:
                    names.append(name)
                    kinds[name] = datatype
                assert kinds[name] == datatype
                return "$" + str(names.index(name)+1) + "::" + datatype

            prepared = re.sub(
                r"%\(([A-Za-z0-9_]+)\)s::"
                r"(TIMESTAMP WITH TIME ZONE|VARCHAR\[\]|VARCHAR|INTEGER|TEXT)",
                positional, str(compiled),
            )
            assert set(names) == set(compiled.params) and "%(" not in prepared
            with repo.engine.connect() as connection:
                cursor = connection.connection.driver_connection.cursor()
                cursor.execute("SET LOCAL statement_timeout='5s'")
                cursor.execute("PREPARE batch_kind (" + ",".join(kinds[n] for n in names)
                               + ") AS " + prepared)
                execute = pgsql.SQL("EXECUTE batch_kind ({})").format(pgsql.SQL(",").join(
                    pgsql.Literal(compiled.params[n]) for n in names
                ))
                results = []
                for mode in ("force_custom_plan", "force_generic_plan"):
                    cursor.execute("SET LOCAL plan_cache_mode=" + mode)
                    cursor.execute(execute)
                    results.append(cursor.fetchall())
                    cursor.execute(pgsql.SQL("EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) ") + execute)
                    plan = cursor.fetchone()[0][0]

                    def projection_scans(node):
                        if node.get("Relation Name") == "weather_current_values":
                            yield node
                        for child in node.get("Plans", []):
                            yield from projection_scans(child)

                    scans = list(projection_scans(plan["Plan"]))
                    examined = sum((node["Actual Rows"] + node.get("Rows Removed by Filter", 0))
                                   * node["Actual Loops"] for node in scans)
                    # 제공처 미지정은 (위치, metric) 대표 하나씩 — 60 × 6 = 360행.
                    # 제공처 필터는 전용 색인을 0051이 지워(소유자 결정 2026-12-04, 관리 지도 소스
                    # 필터만 쓰는 길) 선택 제공처마다 위치의 그 종류 slice를 읽는다 — 제공처 하나에
                    # 60 × 6 metric × 80 시각 = 28,800행(둘이면 57,600행)이 상한이다. 다른 종류·
                    # 다른 위치의 행은 읽지 않는다.
                    # 0052(ADR-109) 뒤 색인은 대상 시각까지라 Incremental Sort가 같은 대상
                    # 시각 묶음을 끝까지 읽고 다음 묶음 첫 행 하나를 더 본다 — 대표 하나당
                    # 2행(720행)이 상한이다.
                    bound = 720 if provider is None else 60 * 6 * 80 * len(provider)
                    assert scans and examined <= bound, (kind, provider, mode, examined)
                    # 제공처 둘의 상한(57,600)은 fixture 표 전체와 같아 상한만으로는 전체 훑기를
                    # 못 잡는다. 포인터 표 접근이 색인 경로인지 따로 본다(enable_seqscan은 켠 채).
                    assert all(node["Node Type"] != "Seq Scan" for node in scans), (
                        kind, provider, mode, [node["Node Type"] for node in scans],
                    )
                    statistics.append({"kind": kind, "provider": provider, "mode": mode,
                                       "milliseconds": plan["Execution Time"],
                                       "hit": plan["Plan"].get("Shared Hit Blocks", 0),
                                       "read": plan["Plan"].get("Shared Read Blocks", 0),
                                       "temp": plan["Plan"].get("Temp Written Blocks", 0)})
                assert results[0] == results[1]
                assert len(results[0]) == (0 if provider == ["missing"] else 360)
                cursor.execute("DEALLOCATE batch_kind")
            started = perf_counter()
            rows = repo.marker_values_many(ids, kinds=[kind], providers=provider, now=now)
            assert perf_counter()-started < 5
            for values in rows.values():
                if provider == ["missing"]:
                    assert not values
                else:
                    assert len(values) == 6
                    assert all(value.value_number == (79 if provider else 0) for value in values)
                    assert all(value.provider == ("selected" if provider else "other")
                               for value in values)
    # 3일보다 오래되었어도 명시된 종료시각이 지나지 않은 특보는 유지해야 한다.
    repo.record_source(source_record_key="batch-alert", provider="selected",
                       dataset_key="weather_alert", source_entity_type="response",
                       source_entity_id="fixture", payload={}, fetched_at=now)
    alerts = [WeatherValue(
        location_id=location, provider="selected", dataset_key="weather_alert",
        weather_domain="weather_alert", forecast_style="observed", metric_key="ALERT",
        value_text="장기 특보", target_at=now-timedelta(days=8), known_at=now,
        valid_until=now+timedelta(days=1), source_record_key="batch-alert",
    ) for location in ids]
    repo.upsert_values(alerts)
    with repo.engine.begin() as connection:
        # 대량 fixture 적재의 FK 내부 계획에 생기는 JIT 비용은 조회 측정과 분리한다.
        connection.exec_driver_sql("SET LOCAL jit=off")
        connection.exec_driver_sql("SET LOCAL statement_timeout=30000")
        connection.execute(text("""
            INSERT INTO weather_values
            (value_id,location_id,provider,dataset_key,weather_domain,forecast_style,metric_key,
             value_text,target_at,known_at,collected_at,valid_until,
             normalization_version,source_record_key)
            SELECT 'expired-'||l||'-'||slot, 'batch-work-'||l, 'selected',
                   'weather_alert','weather_alert','observed','ALERT','종료된 특보',
                   :now - (4*24+slot)*interval '1 hour',:now,:now,:now-interval '1 hour',
                   'fixture','batch-alert'
            FROM generate_series(0,59) l CROSS JOIN generate_series(0,52) slot
        """), {"now": now})
        connection.execute(text("""
            INSERT INTO weather_current_values
            (value_id,location_id,provider,dataset_key,weather_domain,forecast_style,
             metric_key,target_at,known_at,source_record_key)
            SELECT value_id,location_id,provider,dataset_key,weather_domain,forecast_style,
                   metric_key,target_at,known_at,source_record_key FROM weather_values
            WHERE value_id LIKE 'expired-%'
        """))
        connection.exec_driver_sql("ANALYZE weather_current_values")
    started = perf_counter()
    rows = repo.marker_values_many(ids, kinds=["alert"], providers=["selected"], now=now)
    alert_seconds = perf_counter()-started
    assert alert_seconds < 5
    print("60지점 장기 특보 조회 초:", alert_seconds)
    assert all(len(values) == 1 and values[0].value_text == "장기 특보"
               for values in rows.values())
    print("60지점 계획 통계:", statistics)
    repo.engine.dispose()


def test_marker_maximum_location_alert_keys_are_chunked_before_global_limit(
    weather_test_database_url,
):
    """API 최대 500지점에서도 pointer 스트림은 512행이며 최종 winner를 유지한다."""
    from sqlalchemy import event

    repo = WeatherRepository(weather_test_database_url)
    repo.create_schema()
    now = datetime.now(UTC)
    ids = [f"maximum-alert-{i}" for i in range(500)]
    for location in ids:
        repo.upsert_location(WeatherLocation(location_id=location, name=location,
                                            latitude=37, longitude=127))
    repo.record_source(source_record_key="maximum-alert", provider="fixture",
                       dataset_key="weather_alert", source_entity_type="response",
                       source_entity_id="fixture", payload={}, fetched_at=now)
    repo.upsert_values([
        WeatherValue(location_id=location, provider="fixture", dataset_key="weather_alert",
                     weather_domain="weather_alert", forecast_style="observed", metric_key="ALERT",
                     value_text=label, target_at=now-timedelta(days=days), known_at=now,
                     valid_until=now+timedelta(days=1), source_record_key="maximum-alert")
        for location in ids for days, label in [(9, "먼 특보"), (8, "가까운 특보")]
    ])
    batches = []
    stream_limits = []

    def record(connection, cursor, statement, parameters, context, executemany):
        if isinstance(parameters, dict) and "alert_value_ids" in parameters:
            batches.append((len(parameters["alert_value_ids"]), len(parameters)))
        if context.execution_options.get("yield_per"):
            stream_limits.append(context.execution_options["yield_per"])

    event.listen(repo.engine, "before_cursor_execute", record)
    try:
        result = repo.marker_values_many(ids, kinds=["alert"], limit_per_location=1, now=now)
        assert len(result) == 500
        assert all(len(rows) == 1 and rows[0].value_text == "가까운 특보"
                   for rows in result.values())
        assert batches == []
        # 특보구역이 없는 위치는 다른 제공처의 특보와 KMA 표식 한 행을 따로 읽는다.
        assert stream_limits == [512, 512]
    finally:
        event.remove(repo.engine, "before_cursor_execute", record)
        repo.engine.dispose()


def test_sixty_location_provider_markers_without_kinds_read_only_marker_slices(
    weather_test_database_url,
):
    """공개 ``markers?provider=``(종류 미지정)도 (위치, metric) 마커 범위만 읽는다.

    제공처 전용 색인은 0051이 지웠다. 위치·제공처 prefix로 읽으면 lateral마다 그 제공처의 위치 행
    전체(비마커 metric 포함)를 읽으므로, 관측·실황과 예보를 따로 종류별 마커 부분 색인으로 찾는다.
    fixture에는 비마커 metric·요청하지 않은 위치를 섞어 "표 전체"보다 상한이 확실히 작게 한다.
    """
    import json

    from sqlalchemy import event

    repo = WeatherRepository(weather_test_database_url)
    repo.create_schema()
    now = datetime(2026, 10, 27, 0, tzinfo=UTC)
    ids = [f"pw-{i}" for i in range(60)]
    for location in ids + [f"pw-noise-{i}" for i in range(60)]:
        repo.upsert_location(WeatherLocation(location_id=location, name=location,
                                            latitude=37, longitude=127))
    repo.record_source(source_record_key="pw", provider="fixture", dataset_key="weather",
                       source_entity_type="response", source_entity_id="fixture", payload={},
                       fetched_at=now)
    with repo.engine.begin() as connection:
        connection.exec_driver_sql("SET LOCAL jit=off")
        connection.exec_driver_sql("SET LOCAL statement_timeout=60000")
        # 위치마다: 'other'·'selected'의 관측 20시각·단기 20시각 × 마커 metric 6개, 'selected'의
        # 비마커 metric REH 200시각(위치·제공처 prefix로 읽으면 함께 읽히는 행). PTY는 'selected'가
        # 예보만 가진다(관측이 없으면 예보가 대표).
        connection.execute(text("""
            INSERT INTO weather_values
            (value_id,location_id,provider,dataset_key,weather_domain,forecast_style,metric_key,
             value_number,target_at,known_at,collected_at,normalization_version,source_record_key)
            SELECT 'pw-'||l||'-'||p||'-'||style||'-'||metric||'-'||slot, l, p, 'weather_'||p,
                   'weather', style, metric,
                   slot + CASE WHEN style='observed' THEN 1000 ELSE 2000 END
                        + CASE WHEN p='selected' THEN 10000 ELSE 0 END,
                   :now + (CASE WHEN style='observed' THEN -slot ELSE slot END)*interval '1 hour',
                   :now - slot*interval '1 minute', :now, 'fixture', 'pw'
            FROM unnest(CAST(:locations AS text[])) l
            CROSS JOIN unnest(ARRAY['other','selected']) p
            CROSS JOIN generate_series(0,19) slot
            CROSS JOIN unnest(ARRAY['observed','short']) style
            CROSS JOIN unnest(ARRAY['TEMP','T1H','TMP','WEATHER_CODE','SKY','PTY']) metric
            WHERE NOT (p='selected' AND metric='PTY' AND style='observed')
            UNION ALL
            SELECT 'pw-'||l||'-selected-short-REH-'||slot, l, 'selected', 'weather_selected',
                   'weather', 'short', 'REH', slot, :now + slot*interval '1 hour',
                   :now, :now, 'fixture', 'pw'
            FROM unnest(CAST(:locations AS text[])) l CROSS JOIN generate_series(0,199) slot
        """), {"now": now, "locations": ids + [f"pw-noise-{i}" for i in range(60)]})
        for location in ids + [f"pw-noise-{i}" for i in range(60)]:
            connection.execute(text("""
                INSERT INTO weather_current_values
                (value_id,location_id,provider,dataset_key,weather_domain,forecast_style,
                 metric_key,target_at,known_at,source_record_key)
                SELECT value_id,location_id,provider,dataset_key,weather_domain,forecast_style,
                       metric_key,target_at,known_at,source_record_key FROM weather_values
                WHERE location_id=:location
            """), {"location": location})
        connection.exec_driver_sql("ANALYZE weather_current_values")
        table_rows = connection.scalar(text("SELECT count(*) FROM weather_current_values"))
        # 새 길이 읽을 수 있는 최대: 요청 위치의 마커 metric 행(관측·예보 범위 각각 한 번).
        bound = connection.scalar(text(
            "SELECT count(*) FROM weather_current_values WHERE location_id = ANY(:ids) "
            "AND metric_key IN ('TEMP','T1H','TMP','WEATHER_CODE','SKY','PTY')"
        ), {"ids": ids})
        # 예전 한 정렬과 같은 규칙으로 고른 기대 승자(관측·실황 우선, 그다음 revision).
        expected = {
            (row.location_id, row.metric_key): row.value_number
            for row in connection.execute(text("""
                SELECT DISTINCT ON (c.location_id, c.metric_key) c.location_id, c.metric_key,
                       v.value_number
                FROM weather_current_values c JOIN weather_values v USING (value_id, known_at)
                WHERE c.location_id = ANY(:ids) AND c.provider = 'selected'
                  AND c.metric_key IN ('TEMP','T1H','TMP','WEATHER_CODE','SKY','PTY')
                ORDER BY c.location_id, c.metric_key,
                         CASE WHEN c.forecast_style IN ('observed','nowcast') THEN 0 ELSE 1 END,
                         c.known_at DESC NULLS LAST, c.source_record_key DESC NULLS LAST,
                         c.value_id DESC
            """), {"ids": ids})
        }
    assert bound * 2 < table_rows

    statements = []

    def record(conn, cursor, statement, parameters, context, executemany):
        if "provider_marker_representatives" in statement:
            statements.append((statement, parameters))

    event.listen(repo.engine, "before_cursor_execute", record)
    try:
        rows = repo.marker_values_many(ids, providers=["selected"], now=now)
    finally:
        event.remove(repo.engine, "before_cursor_execute", record)
    got = {(location, value.metric_key): value.value_number
           for location, values in rows.items() for value in values}
    assert got == expected and len(got) == 60 * 6
    assert all(float(number) >= 10000 for number in got.values())  # 모두 'selected'

    statement, parameters = statements[0]
    with repo.engine.connect() as connection:
        plan = connection.exec_driver_sql(
            "EXPLAIN (ANALYZE, FORMAT JSON) " + statement, parameters
        ).scalar_one()

    def projection_scans(node):
        if node.get("Relation Name") == "weather_current_values":
            yield node
        for child in node.get("Plans", []):
            yield from projection_scans(child)

    scans = list(projection_scans(plan[0]["Plan"]))
    assert scans and all(node["Node Type"] != "Seq Scan" for node in scans), json.dumps(plan)
    examined = sum((node["Actual Rows"] + node.get("Rows Removed by Filter", 0))
                   * node["Actual Loops"] for node in scans)
    # EXPLAIN은 loop당 평균 행 수를 정수로 반올림해 적는다(두 값 각각 ±0.5) — loop 수만큼 여유.
    rounding = sum(node["Actual Loops"] for node in scans)
    assert examined <= bound + rounding, (examined, bound, table_rows, [
        (node["Node Type"], node.get("Index Name"), node["Actual Rows"],
         node.get("Rows Removed by Filter"), node["Actual Loops"]) for node in scans])
